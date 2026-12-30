"""ONS desde 2022. Sem DuckDB, SQLite, CSV local ou cache de periodos.
Somente o Parquet em construcao usa disco. Processamento mensal em RAM.
"""
import csv, gc, itertools, json, logging, math, os, re, sys, unicodedata
from datetime import datetime, timedelta
import calendar
from pathlib import Path
from urllib.parse import quote, urlparse
import requests, certifi, psutil
import pyarrow as pa
import pyarrow.parquet as pq
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

ROOT=Path(__file__).resolve().parent
LOG=logging.getLogger('ons')
PACKAGES={'restricao_coff_eolica_usi':'EOLICA','restricao_coff_fotovoltaica':'FOTOVOLTAICA','fator-capacidade-2':'FC','energia-vertida-turbinavel':'HIDRO'}
GNR='val_geracaonaorealizadaapurada'
VALUES=['val_disponibilidade','val_geracao','val_geracaolimitada',GNR,'val_geracaoreferencia','val_geracaoreferenciafinal']
TEXTS=['ceg','cod_origemrestricao','cod_razaorestricao','dsc_restricao','id_estado','id_ons','id_pontoconexao','id_subsistema','nom_agenteoperador','nom_estado','nom_pontoconexao','nom_subsistema','nom_usina','num_minutos_cnf','num_minutos_ene','num_minutos_rel','num_minutos_restricao','cod_usina']
ALIASES={'cod_razao_restricao':'cod_razaorestricao','cod_origem_restricao':'cod_origemrestricao','val_geracao_referencia':'val_geracaoreferencia','val_geracao_referencia_final':'val_geracaoreferenciafinal','val_geracao_verificada':'val_geracao','val_geracao_limitada':'val_geracaolimitada','val_geracao_nao_realizada_apurada':GNR}
FIELDS=[('fonte_energia',pa.string()),('usina_chave',pa.string()),('din_instante',pa.timestamp('us')),('qtd_semi_horas',pa.int64()),('hora_completa',pa.string()),('origem_gnr',pa.string())]
for c in VALUES: FIELDS.extend([(c,pa.float64()),('qtd_validos_'+c,pa.int64())])
FIELDS += [(c,pa.string()) for c in TEXTS]
FIELDS += [('url_origem',pa.string()),('periodo_arquivo',pa.string()),('semi_hora_classificacao',pa.int64()),('peso_hora',pa.float64()),('val_fatorcapacidade',pa.float64()),('status_fatorcapacidade',pa.string()),('nom_usina_fatorcapacidade',pa.string()),('url_fatorcapacidade',pa.string())]
FIELDS += [(c,pa.string()) for c in ['nom_bacia','nom_rio','nom_reservatorio']]
SCHEMA=pa.schema(FIELDS)
PROCESS=psutil.Process()

def flag(k,default=False): return os.getenv(k,str(default)).lower() in ('true','1','sim','yes')
def env():
 p=ROOT/'.env'
 if not p.exists(): raise ValueError('Mantenha seu .env na pasta do codigo.')
 for line in p.read_text('utf-8-sig').splitlines():
  line=line.strip()
  if line and not line.startswith('#') and '=' in line:
   k,v=line.split('=',1); os.environ.setdefault(k.strip(),v.strip().strip('\"\''))
 if (ROOT/'aliases_colunas.json').exists(): ALIASES.update(json.loads((ROOT/'aliases_colunas.json').read_text('utf-8')))

def memory():
 limit=int(os.getenv('ONS_MAX_RAM_MB','1024'))
 if PROCESS.memory_info().rss>limit*1024*1024:
  raise MemoryError('Limite de RAM do processo atingido. Nenhum banco temporario foi criado. O Parquet anterior sera preservado. ONS_MAX_RAM_MB='+str(limit))

def session():
 s=requests.Session(); s.mount('https://',HTTPAdapter(max_retries=Retry(total=3,backoff_factor=1,status_forcelist=[429,500,502,503,504],allowed_methods=['GET'])))
 if flag('ONS_PROXY_ENABLED'):
  proxy=os.getenv('ONS_PROXY_URL','').strip().rstrip('/')
  if not proxy: raise ValueError('Proxy habilitado sem URL.')
  if '://' not in proxy: proxy='http://'+proxy
  user=os.getenv('ONS_PROXY_USER',''); password=os.getenv('ONS_PROXY_PASSWORD','')
  if user:
   scheme,rest=proxy.split('://',1); proxy=scheme+'://'+quote(user,safe='')+(':'+quote(password,safe='') if password else '')+'@'+rest
  s.proxies.update(http=proxy,https=proxy); s.trust_env=False
 return s

def request(s,url,**kw):
 if urlparse(url).scheme!='https': raise ValueError('Fonte de dados deve usar HTTPS.')
 verify=(os.getenv('ONS_CA_BUNDLE') or certifi.where()) if flag('ONS_VERIFY_SSL',True) else False
 r=s.get(url,timeout=(int(os.getenv('ONS_CONNECT_TIMEOUT','15')),int(os.getenv('ONS_READ_TIMEOUT','180'))),verify=verify,**kw)
 r.raise_for_status(); return r

def norm(x):
 x=unicodedata.normalize('NFKD',x.lstrip('\ufeff').strip())
 return re.sub('[^a-z0-9]+','_',''.join(c for c in x if not unicodedata.combining(c)).lower()).strip('_')

def period(x):
 text=str(x.get('name',''))+' '+x['url']
 m=re.search(r'(?<!\d)(20\d{2})[-_](0[1-9]|1[0-2])(?!\d)',text)
 if m:return '-'.join(m.groups())
 m=re.search(r'(?<!\d)(20\d{2})(?!\d)',text)
 if m:return m.group(1)
 raise ValueError('Periodo nao reconhecido: '+text)

def catalog(s,p):
 with request(s,os.getenv('ONS_BASE_URL','https://dados.ons.org.br/api/3/action/package_show'),params={'id':p}) as r: obj=r.json()
 if not obj.get('success'): raise ValueError('Catalogo sem sucesso: '+p)
 result={}
 for x in obj['result']['resources']:
  if str(x.get('format','')).lower()!='csv' and not urlparse(str(x.get('url',''))).path.lower().endswith('.csv'):continue
  x=dict(x); x['period']=period(x); x['package']=p
  if int(x['period'][:4])<2022:continue
  old=result.get(x['period']); date=str(x.get('last_modified') or x.get('metadata_modified') or '')
  if old is None or date>str(old.get('last_modified') or old.get('metadata_modified') or ''):result[x['period']]=x
 if not result:raise ValueError('Sem CSV desde 2022: '+p)
 return result

def rows(s,item,required):
 with request(s,item['url'],stream=True) as r:
  lines=(b.decode(os.getenv('ONS_CSV_ENCODING','utf-8-sig'),errors='strict')+'\n' for b in r.iter_lines(chunk_size=65536))
  first=next(lines)
  if first.lstrip().lower().startswith(('<html','<!doctype')):raise ValueError('HTML recebido em vez de CSV.')
  reader=csv.reader(itertools.chain([first],lines),csv.Sniffer().sniff(first,delimiters=';,\t|'))
  header=[ALIASES.get(norm(c),norm(c)) for c in next(reader)]
  if len(header)!=len(set(header)):raise ValueError('Cabecalho duplicado.')
  if not set(required)<=set(header):raise ValueError('Faltam campos: '+str(set(required)-set(header)))
  for i,row in enumerate(reader):
   if not row or not any(row):continue
   if len(row)!=len(header):raise ValueError('Linha irregular no CSV.')
   if i%2000==0:memory()
   yield {k:(v.strip() or None) for k,v in zip(header,row)}

def dt(x):
 if not x:raise ValueError('Data vazia.')
 d=datetime.fromisoformat(x)
 if d.tzinfo or d.second or d.microsecond:raise ValueError('Data fora do padrao: '+x)
 return d

def num(x):
 if x is None:return None
 if ',' in x and '.' in x:raise ValueError('Numero ambiguo: '+x)
 n=float(x.replace(',','.'))
 if not math.isfinite(n):raise ValueError('Numero nao finito.')
 return n

def source(x):
 mapping={'eolica':'EOLICA','eol':'EOLICA','solar':'FOTOVOLTAICA','fotovoltaica':'FOTOVOLTAICA','ufv':'FOTOVOLTAICA','solar_fotovoltaica':'FOTOVOLTAICA'}
 key=norm(x or '')
 if key not in mapping:raise ValueError('Tipo FC desconhecido: '+str(x))
 return mapping[key]

def choose(cat,month):return cat.get(month) or cat.get(month[:4])
def same_month(d,month):return d.strftime('%Y-%m')==month

def load_coff(s,cats,month,start_day=1,end_day=32):
 groups={}
 for p in ['restricao_coff_eolica_usi','restricao_coff_fotovoltaica']:
  item=choose(cats[p],month)
  if item is None:
   LOG.warning('Sem recurso %s %s',p,month);continue
  LOG.info('Lendo %s %s',PACKAGES[p],month)
  for rec in rows(s,item,['din_instante',GNR]):
   d=dt(rec['din_instante'])
   if not same_month(d,month):continue
   if not start_day<=d.day<end_day:continue
   if d.minute not in (0,30):raise ValueError('Curtailment fora da semi-hora.')
   ident=next(((c,rec[c]) for c in ['id_ons','cod_usina','nom_usina'] if rec.get(c)),None)
   if not ident:raise ValueError('Usina sem identificador.')
   key=(PACKAGES[p],ident[0]+':'+ident[1],d.replace(minute=0))
   pair=groups.setdefault(key,{})
   if d.minute in pair:raise ValueError('Usina/semi-hora duplicada.')
   # Guarda somente as colunas utilizadas no consolidado.
   small={c:rec.get(c) for c in TEXTS}
   small.update({c:num(rec.get(c)) for c in VALUES})
   small['_url']=item['url']; small['_period']=month
   pair[d.minute]=small
 return groups

def load_fc(s,cat,month,wanted,start_day=1,end_day=32):
 item=choose(cat,month); factors={}
 if item is None:return factors
 LOG.info('Lendo FC %s uma vez para eolica e solar',month)
 for rec in rows(s,item,['din_instante','id_ons','nom_tipousina','val_fatorcapacidade']):
  d=dt(rec['din_instante'])
  if not same_month(d,month):continue
  if not start_day<=d.day<end_day:continue
  if d.minute!=0:raise ValueError('FC nao horario.')
  key=(source(rec['nom_tipousina']),rec['id_ons'],d)
  if key not in wanted:continue
  value=num(rec['val_fatorcapacidade']); name=rec.get('nom_usina_conjunto')
  if key not in factors:factors[key]=[value,name,item['url'],False]
  elif factors[key][0]!=value:factors[key][3]=True
 return factors

def combine(values):
 values=list(dict.fromkeys(x for x in values if x is not None))
 return ','.join(values) if values else None

def aggregate(key,pair):
 src,plant,hour=key
 classified={(r.get('cod_razaorestricao'),r.get('cod_origemrestricao')) for r in pair.values() if r.get('cod_razaorestricao') or r.get('cod_origemrestricao')}
 split=len(classified)>1
 buckets=[[(minute,r)] for minute,r in sorted(pair.items())] if split else [list(sorted(pair.items()))]
 for bucket in buckets:
  records=[r for _,r in bucket]
  out={'fonte_energia':src,'usina_chave':plant,'din_instante':hour,'qtd_semi_horas':len(records),'hora_completa':'SIM' if len(records)==2 else 'NAO','origem_gnr':'ONS' if any(r[GNR] is not None for r in records) else 'SEM_DADOS','semi_hora_classificacao':(1 if bucket[0][0]==0 else 2) if split else None,'peso_hora':len(records)/2}
  for c in VALUES:
   vals=[r[c] for r in records if r[c] is not None]
   out[c]=sum(vals)/len(vals) if vals else None;out['qtd_validos_'+c]=len(vals)
  for c in TEXTS:out[c]=combine([r[c] for r in records])
  out['url_origem']=combine([r['_url'] for r in records]);out['periodo_arquivo']=combine([r['_period'] for r in records])
  yield out

def add_fc(out,factors):
 out.update(val_fatorcapacidade=None,status_fatorcapacidade='SEM_CORRESPONDENCIA',nom_usina_fatorcapacidade=None,url_fatorcapacidade=None)
 ident=out.get('id_ons')
 if not ident:out['status_fatorcapacidade']='SEM_ID_ONS';return out
 f=factors.get((out['fonte_energia'],ident,out['din_instante']))
 if f is None:return out
 value,name,url,conflict=f
 out.update(nom_usina_fatorcapacidade=name,url_fatorcapacidade=url)
 if conflict:out['status_fatorcapacidade']='FC_DUPLICADO_CONFLITANTE';return out
 out['val_fatorcapacidade']=value
 if value is None:out['status_fatorcapacidade']='FC_NULO'
 elif name and out.get('nom_usina') and name.strip().lower()!=out['nom_usina'].strip().lower():out['status_fatorcapacidade']='ID_HORA_OK_NOME_DIFERENTE'
 else:out['status_fatorcapacidade']='ID_HORA_OK'
 return out

class Writer:
 def __init__(self,path):self.writer=pq.ParquetWriter(path,SCHEMA,compression='zstd');self.batch=[];self.total=0
 def add(self,row):
  self.batch.append(row);self.total+=1
  if len(self.batch)>=int(os.getenv('ONS_OUTPUT_BATCH_ROWS','2000')):self.flush()
 def flush(self):
  if self.batch:
   memory();table=pa.Table.from_pylist(self.batch,schema=SCHEMA);self.writer.write_table(table);self.batch=[]
 def close(self):
  try:self.flush()
  finally:self.writer.close()

def hidro(s, cat, month, writer):
    item = choose(cat, month)

    if item is None:
        raise ValueError(
            "Recurso HIDRO/EVT nao encontrado para " + month
        )

    LOG.info("Lendo HIDRO/EVT %s", month)

    groups = {}
    seen = set()

    nomes_submercados = {
        "N": "NORTE",
        "NE": "NORDESTE",
        "SE": "SUDESTE",
        "S": "SUL",
    }

    obrigatorias = [
        "din_instante",
        "nom_agente",
        "id_subsistema",
        "val_geracao",
        "val_energiavertidaturbinavel",
    ]

    for rec in rows(s, item, obrigatorias):
        instante = dt(rec["din_instante"])

        if not same_month(instante, month):
            continue

        if instante.minute != 0:
            raise ValueError(
                "Registro HIDRO fora da granularidade horaria: "
                + str(instante)
            )

        agente = (rec.get("nom_agente") or "").strip()

        if not agente:
            raise ValueError("Registro HIDRO com nom_agente vazio.")

        subsistema = (
            rec.get("id_subsistema") or ""
        ).strip().upper()

        if subsistema not in nomes_submercados:
            raise ValueError(
                "Submercado HIDRO invalido: "
                + repr(subsistema)
                + " | agente: "
                + agente
            )

        # Nunca agrupa submercados diferentes.
        chave = (
            agente,
            instante,
            subsistema,
        )

        identidade = (
            agente,
            instante,
            subsistema,
            rec.get("cod_usina"),
            rec.get("nom_reservatorio"),
        )

        if identidade in seen:
            raise ValueError(
                "Registro HIDRO duplicado por "
                "agente/submercado/reservatorio/hora: "
                + str(identidade)
            )

        seen.add(identidade)

        registro = {
            "fonte_energia": "HIDRO",
            "usina_chave": (
                "nom_usina:"
                + agente
                + "|submercado:"
                + subsistema
            ),
            "din_instante": instante,
            "nom_usina": agente,
            "id_subsistema": subsistema,
            "nom_subsistema": nomes_submercados[subsistema],
            "cod_razaorestricao": "EVT",
            "dsc_restricao": "Energia Vertida Turbinavel",
            "qtd_semi_horas": None,
            "hora_completa": "SIM",
            "peso_hora": 1.0,
            "semi_hora_classificacao": None,
            "status_fatorcapacidade": "NAO_APLICAVEL_HIDRO",
            "url_origem": item["url"],
            "periodo_arquivo": month,
        }

        for coluna in VALUES:
            coluna_origem = (
                "val_energiavertidaturbinavel"
                if coluna == GNR
                else coluna
            )

            valor = num(rec.get(coluna_origem))

            registro[coluna] = valor
            registro["qtd_validos_" + coluna] = int(
                valor is not None
            )

        registro["origem_gnr"] = (
            "ONS"
            if registro[GNR] is not None
            else "SEM_DADOS"
        )

        descricoes = [
            "nom_bacia",
            "nom_rio",
            "nom_reservatorio",
            "cod_usina",
        ]

        for coluna in descricoes:
            registro[coluna] = rec.get(coluna)

        if chave not in groups:
            groups[chave] = registro
            continue

        anterior = groups[chave]

        # Mantem a soma de reservatorios da versao anterior,
        # agora somente dentro do mesmo agente/hora/submercado.
        for coluna in VALUES:
            valor = registro[coluna]

            if valor is not None:
                anterior[coluna] = (
                    anterior[coluna]
                    if anterior[coluna] is not None
                    else 0.0
                ) + valor

            anterior["qtd_validos_" + coluna] += (
                registro["qtd_validos_" + coluna]
            )

        for coluna in descricoes:
            anterior[coluna] = combine(
                [
                    anterior.get(coluna),
                    registro.get(coluna),
                ]
            )

        anterior["origem_gnr"] = (
            "ONS"
            if anterior[GNR] is not None
            else "SEM_DADOS"
        )

    if not groups:
        raise ValueError(
            "Nenhum registro HIDRO/EVT encontrado para "
            + month
            + ". O periodo nao sera publicado como completo."
        )

    for registro in groups.values():
        writer.add(registro)

    writer.flush()

    LOG.info(
        "HIDRO/EVT %s concluido: %s linhas por agente/hora/submercado",
        month,
        len(groups),
    )

 

def main():
 env()
 if not flag('ONS_VERIFY_SSL',True):LOG.warning('TLS sem validacao: use somente se autorizado pelo TI.')
 output=ROOT/'ons_cortes_fc_evt_desde_2022.parquet';tmp=output.with_suffix('.parquet.tmp')
 if tmp.exists():tmp.unlink()
 writer=None
 try:
  with session() as s:
   cats={p:catalog(s,p) for p in PACKAGES}
   months=set()
   for cat in cats.values():
    for per in cat:
     if len(per)==7:months.add(per)
     else:months.update(per+'-'+str(m).zfill(2) for m in range(1,13))
   writer=Writer(tmp)
   for month in sorted(months):
    LOG.info('Processando %s | RAM %.0f MB',month,PROCESS.memory_info().rss/1024**2)
    days=int(os.getenv('ONS_DIAS_POR_BLOCO','7'))
    if not 1<=days<=31:raise ValueError('ONS_DIAS_POR_BLOCO deve estar entre 1 e 31.')
    last=calendar.monthrange(int(month[:4]),int(month[5:]))[1]
    for start in range(1,last+1,days):
     end=min(start+days,last+1)
     LOG.info('Bloco %s dias %s a %s',month,start,end-1)
     groups=load_coff(s,cats,month,start,end)
     wanted={(key[0],r['id_ons'],key[2]) for key,pair in groups.items() for r in pair.values() if r.get('id_ons')}
     factors=load_fc(s,cats['fator-capacidade-2'],month,wanted,start,end) if wanted else {}
     for key,pair in groups.items():
      for out in aggregate(key,pair):writer.add(add_fc(out,factors))
     writer.flush();del groups,wanted,factors;gc.collect()
    hidro(s,cats['energia-vertida-turbinavel'],month,writer);gc.collect()
    memory()
   if writer.total==0:raise ValueError('Resultado vazio.')
   writer.close();writer=None
  tmp.replace(output);LOG.info('CONCLUIDO: %s',output)
 finally:
  if writer is not None:
   try:writer.writer.close()
   except Exception:pass
  tmp.unlink(missing_ok=True)

if __name__=='__main__':
 logging.basicConfig(level=logging.INFO,format='%(asctime)s | %(levelname)s | %(message)s')
 try:main()
 except KeyboardInterrupt:LOG.error('Interrompido. Consolidado anterior preservado.');sys.exit(130)
 except requests.RequestException:LOG.error('Falha de rede/proxy/certificado. Consolidado anterior preservado.');sys.exit(1)
 except Exception as e:LOG.error('Falha: %s',e);sys.exit(1)
