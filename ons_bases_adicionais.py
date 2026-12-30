"""Quatro bases ONS desde 2022, CSV remoto em streaming -> Parquets separados.
Requer etl_ons_baixo_disco.py e .env na mesma pasta (conexao existente).
Nao altera consolidado_ons.parquet.
"""
import argparse,csv,importlib.util,itertools,json,logging,math,os,re,sys
from datetime import datetime,timedelta,timezone
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parent
LOG=logging.getLogger('ons_adicionais')
CONFIG={
 'ear':('ear-diario-por-subsistema','ear_diario_subsistema.parquet'),
 'ena':('ena-diario-por-subsistema','ena_diario_subsistema.parquet'),
 'geracao':('geracao-usina-2','geracao_usina_horaria.parquet'),
 'termica':('geracao-termica-despacho-2','geracao_termica_despacho.parquet')}
VERSION=2

def load_base():
 p=ROOT/'etl_ons_baixo_disco.py'
 if not p.exists():raise FileNotFoundError('Mantenha etl_ons_baixo_disco.py nesta pasta.')
 spec=importlib.util.spec_from_file_location('ons_base',p);b=importlib.util.module_from_spec(spec);spec.loader.exec_module(b);b.env();return b

def period(r):
 t=str(r.get('name',''))+' '+str(r.get('url',''))
 m=re.search(r'(?<!\d)(20\d{2})[-_](0[1-9]|1[0-2])(?!\d)',t)
 if m:return '-'.join(m.groups())
 m=re.search(r'(?<!\d)(20\d{2})(?!\d)',t)
 return m.group(1) if m else None

def resources(base,s,p,current):
 with base.request(s,'https://dados.ons.org.br/api/3/action/package_show',params={'id':p}) as r:obj=r.json()
 if not obj.get('success'):raise ValueError('Falha no catalogo '+p)
 result={}
 for r in obj['result']['resources']:
  if str(r.get('format','')).strip().upper()!='CSV':continue
  per=period(r)
  if not per or per<'2022' or per[:4]>current[:4] or (len(per)==7 and per>current):continue
  old=result.get(per)
  stamp=lambda x:str(x.get('last_modified') or x.get('metadata_modified') or '')
  if old is None or stamp(r)>stamp(old):result[per]=r
 # Evita sobreposicao anual/mensal; exige cobertura completa se coexistirem.
 for year in [p for p in result if len(p)==4]:
  monthly=[p for p in result if p.startswith(year+'-')]
  if monthly:
   expected=int(current[5:]) if year==current[:4] else 12
   if len(monthly)!=expected:raise ValueError('Recursos anual/mensal sobrepostos com cobertura parcial: '+year)
   del result[year]
 if not result:raise ValueError('Sem CSV desde 2022: '+p)
 return dict(sorted(result.items()))

def signature(r):
 return {'version':VERSION,**{k:r.get(k) for k in ['id','url','last_modified','metadata_modified','hash','size']}}

def number(x):
 if x is None:return None
 if ',' in x and '.' in x:raise ValueError('Numero ambiguo: '+x)
 n=float(x.replace(',','.'))
 if not math.isfinite(n):raise ValueError('Numero nao finito.')
 return n

COLUNAS_DATA = {
    "din_instante",
    "din_data",
    "ear_data",
    "ena_data",
}


def field_type(c):
    if c in COLUNAS_DATA or c.startswith("din_"):
        return pa.timestamp("us")

    if c.startswith("val_"):
        return pa.float64()

    return pa.string()

def convert(c, x):
    x = x.strip() if x is not None else None

    if not x:
        return None

    if c in COLUNAS_DATA or c.startswith("din_"):
        d = datetime.fromisoformat(x)

        if d.tzinfo is not None:
            raise ValueError(
                "Data com fuso inesperado: " + x
            )

        return d

    if c.startswith("val_"):
        return number(x)

    return x

def write_resource(base,s,r,per,target):
 tmp=target.with_suffix('.parquet.tmp');tmp.unlink(missing_ok=True);writer=None;count=0
 try:
  with base.request(s,r['url'],stream=True) as response:
   lines=(b.decode('utf-8-sig',errors='strict')+'\n' for b in response.iter_lines(chunk_size=65536))
   first=next(lines)
   if first.lstrip().lower().startswith(('<html','<!doctype')):raise ValueError('HTML recebido no lugar de CSV.')
   data=csv.reader(itertools.chain([first],lines),csv.Sniffer().sniff(first,delimiters=';,\t|'))
   header=[c.lstrip('\ufeff').strip().lower() for c in next(data)]
   if len(header)!=len(set(header)):raise ValueError('Cabecalho duplicado.')
   datecol = next(
       (
           c
           for c in [
               "din_instante",
               "din_data",
               "ear_data",
               "ena_data",
           ]
           if c in header
       ),
       None,
   )

   if datecol is None:
       raise ValueError(
           "Coluna de data nao reconhecida. Colunas recebidas: "
           + str(header)
       )
   if any(c in header for c in ['url_origem','periodo_arquivo']):raise ValueError('Campos de rastreabilidade ja existem na fonte.')
   schema=pa.schema([(c,field_type(c)) for c in header]+[('url_origem',pa.string()),('periodo_arquivo',pa.string())])
   writer=pq.ParquetWriter(tmp,schema,compression='zstd');batch=[]
   def flush():
    if batch:
     if hasattr(base,'memory'):base.memory()
     writer.write_table(pa.Table.from_pylist(batch,schema=schema))
   for row in data:
    if not row or not any(row):continue
    if len(row)!=len(header):raise ValueError('Linha CSV irregular.')
    record={c:convert(c,x) for c,x in zip(header,row)}
    d=record[datecol]
    if d is None:raise ValueError('Data vazia.')
    if d.year<2022:continue
    if str(d.year)!=per[:4] or (len(per)==7 and d.strftime('%Y-%m')!=per):raise ValueError('Data fora do periodo do recurso: '+per)
    record.update(url_origem=r['url'],periodo_arquivo=per);batch.append(record);count+=1
    if len(batch)>=2000:flush();batch=[]
   flush()
  writer.close();writer=None
  if count==0:raise ValueError('Recurso vazio: '+per)
  with pq.ParquetFile(tmp) as check:
   if check.metadata.num_rows!=count:raise ValueError('Contagem Parquet divergente.')
  tmp.replace(target);return count
 finally:
  if writer is not None:writer.close()
  tmp.unlink(missing_ok=True)

def merge(paths,target,base):
 schemas=[];expected=0
 for p in paths:
  with pq.ParquetFile(p) as f:schemas.append(f.schema_arrow);expected+=f.metadata.num_rows
 schema=pa.unify_schemas(schemas)
 tmp=target.with_suffix('.parquet.tmp');tmp.unlink(missing_ok=True);writer=None;count=0
 try:
  writer=pq.ParquetWriter(tmp,schema,compression='zstd')
  for p in paths:
   with pq.ParquetFile(p) as f:
    for batch in f.iter_batches(batch_size=2000):
     if hasattr(base,'memory'):base.memory()
     t=pa.Table.from_batches([batch])
     for field in schema:
      if field.name not in t.column_names:t=t.append_column(field.name,pa.nulls(t.num_rows,type=field.type))
     t=t.select(schema.names).cast(schema,safe=True);writer.write_table(t);count+=t.num_rows
  writer.close();writer=None
  with pq.ParquetFile(tmp) as check:
   if count!=expected or check.metadata.num_rows!=expected:raise ValueError('Contagem consolidada divergente.')
  tmp.replace(target)
 finally:
  if writer is not None:writer.close()
  tmp.unlink(missing_ok=True)

def save(path,state):
 tmp=path.with_suffix('.json.tmp');tmp.write_text(json.dumps(state,ensure_ascii=False,indent=2),encoding='utf-8');tmp.replace(path)

def main():
 parser=argparse.ArgumentParser();parser.add_argument('--bases',nargs='+',choices=list(CONFIG),default=list(CONFIG));parser.add_argument('--forcar',action='store_true');args=parser.parse_args()
 base=load_base();current=datetime.now(timezone(timedelta(hours=-3))).strftime('%Y-%m')
 y,m=map(int,current.split('-'));previous=f'{y-1}-12' if m==1 else f'{y}-{m-1:02d}'
 with base.session() as s:
  for key in args.bases:
   package,output=CONFIG[key];folder=ROOT/'ons_adicionais_partes'/key;folder.mkdir(parents=True,exist_ok=True)
   manifest=folder/'manifesto.json';state=json.loads(manifest.read_text('utf-8')) if manifest.exists() else {}
   LOG.info('Consultando catalogo: %s',package);items=resources(base,s,package,current);changed=False;paths=[]
   for per,r in items.items():
    target=folder/(per+'.parquet');sig=signature(r);old=state.get(per,{})
    opened=per in (current,previous) or (len(per)==4 and per==current[:4])
    if args.forcar or opened or old.get('signature')!=sig or not target.exists():
     LOG.info('Lendo pela conexao: %s %s',key,per)
     count=write_resource(base,s,r,per,target);state[per]={'signature':sig,'rows':count};save(manifest,state);changed=True
     LOG.info('Concluido %s %s: %s linhas',key,per,count)
    else:LOG.info('Reutilizado: %s %s',key,per)
    paths.append(target)
   target=ROOT/output
   selected={per:state[per] for per in items}
   if changed or not target.exists() or state.get('_consolidado')!=selected:
    LOG.info('Consolidando: %s',output);merge(paths,target,base);state['_consolidado']=selected;save(manifest,state)
   LOG.info('BASE CONCLUIDA: %s',output)
 LOG.info('CONCLUIDO: bases adicionais desde 2022.')

if __name__=='__main__':
 logging.basicConfig(level=logging.INFO,format='%(asctime)s | %(levelname)s | %(message)s')
 try:main()
 except KeyboardInterrupt:LOG.error('Interrompido. Partes concluidas preservadas.');sys.exit(130)
 except Exception as e:LOG.error('Falha: %s',e);sys.exit(1)
