"""Executa fluxo energetico existente e quatro bases adicionais, sem PLD."""
import subprocess,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parent
if __name__=='__main__':
 for script in ['ons_incremental.py','ons_bases_adicionais.py']:
  path=ROOT/script
  if not path.exists():raise FileNotFoundError('Mantenha '+script+' na pasta.')
  print('EXECUTANDO: '+script,flush=True)
  result=subprocess.run([sys.executable,'-u',str(path)],cwd=ROOT)
  if result.returncode:sys.exit(result.returncode)
 print('CONCLUIDO: fluxo energetico e quatro bases adicionais.',flush=True)
