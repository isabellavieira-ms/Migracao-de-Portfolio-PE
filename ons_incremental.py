"""Camada incremental para etl_ons_baixo_disco.py.
Historico fechado por mes, atualizacao recente e consolidado.
Nao cria bancos ou CSVs locais. Requer o modulo base entregue anteriormente.
"""
import argparse
import gc
import importlib.util
import json
import logging
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent
LOG = logging.getLogger('incremental')


def load_base():
    path = ROOT / 'etl_ons_baixo_disco.py'
    if not path.exists():
        raise FileNotFoundError('Mantenha etl_ons_baixo_disco.py na mesma pasta deste programa.')
    spec = importlib.util.spec_from_file_location('ons_base', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    for name in ['env', 'session', 'catalog', 'load_coff', 'load_fc', 'aggregate', 'add_fc', 'hidro', 'Writer', 'SCHEMA', 'PACKAGES']:
        if not hasattr(module, name):
            raise ValueError('Modulo base incompativel: falta ' + name)
    return module


def save_json(path, data):
    tmp = path.with_suffix('.json.tmp')
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding='utf-8')
    tmp.replace(path)


def month_before(month):
    y, m = map(int, month.split('-'))
    return f'{y-1:04d}-12' if m == 1 else f'{y:04d}-{m-1:02d}'


def valid_month(value):
    if not re.fullmatch(r'20\d{2}-(0[1-9]|1[0-2])', value):
        raise argparse.ArgumentTypeError('Use YYYY-MM.')
    if value < '2022-01':
        raise argparse.ArgumentTypeError('Periodo deve ser desde 2022.')
    return value


def align(table, schema):
    missing = [field.name for field in schema if field.name not in table.column_names]
    for field in schema:
        if field.name in missing:
            table = table.append_column(field.name, pa.nulls(table.num_rows, type=field.type))
    return table.select(schema.names).cast(schema, safe=True)


def import_existing(base, path, folder):
    """Importa o Parquet existente em lotes, sem carregar todo o historico."""
    if not path.exists():
        return {}
    source = pq.ParquetFile(path)
    if 'din_instante' not in source.schema_arrow.names:
        raise ValueError('Parquet existente sem din_instante.')
    # Nao presume que historico sem hidro ou com regra antiga seja equivalente.
    required = ['fonte_energia', 'semi_hora_classificacao', 'peso_hora', 'origem_gnr', 'cod_razaorestricao']
    if any(c not in source.schema_arrow.names for c in required):
        raise ValueError('Parquet existente sem estrutura recente. Use --nao-importar para reconstruir.')
    writers, temps, counts = {}, {}, {}
    try:
        for batch in source.iter_batches(batch_size=2000):
            base.memory()
            table = align(pa.Table.from_batches([batch]), base.SCHEMA)
            origins = set(table['origem_gnr'].to_pylist())
            if 'CALCULADA' in origins or 'MISTA' in origins:
                raise ValueError('Parquet existente contem GNR calculada. Use --nao-importar.')
            dates = table['din_instante'].to_pylist()
            if any(d is None for d in dates):
                raise ValueError('Parquet existente tem data nula.')
            months = [d.strftime('%Y-%m') for d in dates]
            for month in sorted(set(months)):
                if month < '2022-01':
                    continue
                part = table.filter(pa.array([m == month for m in months]))
                if month not in writers:
                    tmp = folder / (month + '.parquet.tmp')
                    temps[month] = tmp
                    writers[month] = pq.ParquetWriter(tmp, base.SCHEMA, compression='zstd')
                    counts[month] = 0
                writers[month].write_table(part)
                counts[month] += part.num_rows
        for writer in writers.values():
            writer.close()
        writers.clear()
        for month, tmp in temps.items():
            tmp.replace(folder / (month + '.parquet'))
        LOG.info('Historico existente importado: %s meses', len(counts))
        return {m: {'rows': n, 'origem': 'parquet_existente'} for m, n in counts.items()}
    finally:
        for writer in writers.values():
            writer.close()
        for tmp in temps.values():
            tmp.unlink(missing_ok=True)


def available_months(catalogs, current):
    months = set()
    for cat in catalogs.values():
        for period in cat:
            if len(period) == 7:
                months.add(period)
            else:
                months.update(period + '-' + str(m).zfill(2) for m in range(1, 13))
    return sorted(m for m in months if '2022-01' <= m <= current)


def has_resource(cat, month):
    return month in cat or month[:4] in cat


def process_month(base, session, catalogs, month, target):
    # Uma leitura por arquivo mensal. Limite de RAM monitorado pelo modulo base.
    tmp = target.with_suffix('.parquet.tmp')
    tmp.unlink(missing_ok=True)
    writer = base.Writer(tmp)
    try:
        LOG.info('Atualizando %s', month)
        groups = base.load_coff(session, catalogs, month, 1, 32)
        wanted = {
            (key[0], rec['id_ons'], key[2])
            for key, pair in groups.items()
            for rec in pair.values()
            if rec.get('id_ons')
        }
        factors = base.load_fc(session, catalogs['fator-capacidade-2'], month, wanted, 1, 32) if wanted else {}
        for key, pair in groups.items():
            for row in base.aggregate(key, pair):
                writer.add(base.add_fc(row, factors))
        writer.flush()
        del groups, wanted, factors
        gc.collect()
        base.hidro(session, catalogs['energia-vertida-turbinavel'], month, writer)
        rows = writer.total
        if not rows:
            raise ValueError('Mes sem dados: ' + month)
        writer.close()
        writer = None
        tmp.replace(target)
        gc.collect()
        return rows
    finally:
        if writer is not None:
            writer.writer.close()
        tmp.unlink(missing_ok=True)


def merge(base, paths, target):
    """Copia lotes compactos. Nao recalcula nem consulta ONS."""
    tmp = target.with_suffix('.parquet.tmp')
    tmp.unlink(missing_ok=True)
    writer = pq.ParquetWriter(tmp, base.SCHEMA, compression='zstd')
    rows = 0
    try:
        for path in paths:
            for batch in pq.ParquetFile(path).iter_batches(batch_size=2000):
                base.memory()
                table = align(pa.Table.from_batches([batch]), base.SCHEMA)
                writer.write_table(table)
                rows += table.num_rows
        writer.close()
        writer = None
        tmp.replace(target)
        return rows
    finally:
        if writer is not None:
            writer.close()
        tmp.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--revisar', nargs='+', type=valid_month, default=[])
    parser.add_argument('--forcar-tudo', action='store_true')
    parser.add_argument('--nao-importar', action='store_true')
    parser.add_argument('--somente-consolidar', action='store_true')
    parser.add_argument('--meses-abertos', type=int, default=2)
    args = parser.parse_args()
    if args.meses_abertos < 1:
        raise ValueError('--meses-abertos deve ser positivo.')
    base = load_base()
    base.env()
    current = datetime.now(timezone(timedelta(hours=-3))).strftime('%Y-%m')
    opened = {current}
    month = current
    for _ in range(args.meses_abertos - 1):
        month = month_before(month)
        opened.add(month)
    folder = ROOT / 'ons_mensal_compacto'
    folder.mkdir(exist_ok=True)
    state_path = ROOT / 'manifesto_incremental.json'
    state = json.loads(state_path.read_text('utf-8')) if state_path.exists() else {}
    if not state and not args.nao_importar and not args.forcar_tudo:
        existing = ROOT / 'ons_cortes_fc_evt_desde_2022.parquet'
        state.update(import_existing(base, existing, folder))
        save_json(state_path, state)
    if not args.somente_consolidar:
        with base.session() as session:
            catalogs = {p: base.catalog(session, p) for p in base.PACKAGES}
            months = available_months(catalogs, current)
            for month in sorted(set(months) | set(args.revisar)):
                target = folder / (month + '.parquet')
                update = args.forcar_tudo or month in opened or month in args.revisar or month not in state or not target.exists()
                if not update:
                    LOG.info('Historico fechado reutilizado: %s', month)
                    continue
                # Nao substitui mes completo por carga parcial sem avisar.
                missing = [p for p in base.PACKAGES if not has_resource(catalogs[p], month)]


                # INICIO DO TRECHO ADICIONADO
                # identifica a fonte de dados fotovoltaicos do ONS
                solar = 'restricao_coff_fotovoltaica'

                # verifica se faltam dados fotovoltaicos no mês atual do processamento
                if solar in missing:

                    # busca o primeiro mês disponível no catálogo fotovoltaico
                    # se o arquivo for anual, considera janeiro daquele ano
                    primeiro_mes_solar = min(
                        (p if len(p) == 7 else p + '-01' for p in catalogs[solar]),
                        default=None
                    )
                    # verifica se o mês está antes do início da série fotovoltaica
                    if primeiro_mes_solar and month < primeiro_mes_solar:

                        # avisa no terminal que o mês será processado sem os dados fotovoltaicos
                        LOG.warning(
                            'Mes %s sem dados fotovoltaicos. Processando demais fontes.',
                            month
                        )
                        # retira a fonte solar da lista de pendências desse mês, permitindo continuar com as demais fontes disponíveis
                        missing.remove(solar)
                # FIM DO TRECHO ADICIONADO


                if missing:
                    if target.exists() and month in state:
                        LOG.warning('Mes %s preservado: fontes ainda sem recurso: %s', month, missing)
                        continue
                    raise ValueError('Mes '+month+' sem recurso de todas as fontes: '+str(missing)+'. Nao foi publicada uma base incompleta.')
                rows = process_month(base, session, catalogs, month, target)
                state[month] = {'rows': rows, 'origem': 'ONS', 'atualizado_em': datetime.now(timezone.utc).isoformat()}
                save_json(state_path, state)
    paths = [folder / (m + '.parquet') for m in sorted(state) if re.fullmatch(r'20\d{2}-\d{2}', m) and (folder / (m + '.parquet')).exists() and '2022-01' <= m <= current]
    if not paths:
        raise ValueError('Nenhum periodo disponivel para consolidar.')
    closed_paths = [p for p in paths if p.stem not in opened]
    update_paths = [p for p in paths if p.stem in opened]
    closed_signature = [[p.stem, state.get(p.stem)] for p in closed_paths]
    historical = ROOT / 'historico_fechado.parquet'
    if not historical.exists() or state.get('_historico') != closed_signature:
        merge(base, closed_paths, historical)
        state['_historico'] = closed_signature
        save_json(state_path, state)
    else:
        LOG.info('Arquivo de historico fechado preservado, sem regravacao.')
    merge(base, update_paths, ROOT / 'atualizacao.parquet')
    merge(base, paths, ROOT / 'consolidado_ons.parquet')
    LOG.info('CONCLUIDO: historico_fechado.parquet, atualizacao.parquet e consolidado_ons.parquet')


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(asctime)s | %(levelname)s | %(message)s')
    try:
        main()
    except KeyboardInterrupt:
        LOG.error('Interrompido. Meses concluidos preservados.'); sys.exit(130)
    except Exception as error:
        LOG.error('Falha: %s', error); sys.exit(1)