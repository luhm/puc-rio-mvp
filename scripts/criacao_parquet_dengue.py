import os
import shutil
import requests
import zipfile
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# ==============================
# CONFIGURAÇÕES
# ==============================

URL = "https://s3.sa-east-1.amazonaws.com/ckan.saude.gov.br/SINAN/Dengue/csv/DENGBR25.csv.zip"

ZIP_PATH = "data/download/DENGBR25.csv.zip"
EXTRACT_PATH = "data/raw/"
PARQUET_PATH = "data/processed/dengue_2025.parquet"

CHUNKSIZE = 100_000

COLUNAS = [
    'SG_UF_NOT',
    'ID_MUNICIP',
    'DT_SIN_PRI',
    'ANO_NASC',
    'CS_SEXO',
    'CS_GESTANT',
    'CS_RACA',
    'CS_ESCOL_N',
    'CLASSI_FIN',
    'EVOLUCAO'
]

# ==============================
# PASTAS
# ==============================

os.makedirs("data/raw", exist_ok=True)
os.makedirs("data/processed", exist_ok=True)
os.makedirs("data/download", exist_ok=True)

# ==============================
# DOWNLOAD
# ==============================

print("Baixando arquivo...")

with requests.get(URL, stream=True) as r:
    r.raise_for_status()
    with open(ZIP_PATH, "wb") as f:
        for chunk in r.iter_content(chunk_size=8192):
            f.write(chunk)

print("Download concluído.")

# ==============================
# LIMPAR PASTA ANTES DE EXTRAIR
# ==============================

print("Limpando pasta de extração...")

if os.path.exists(EXTRACT_PATH):
    shutil.rmtree(EXTRACT_PATH)

os.makedirs(EXTRACT_PATH, exist_ok=True)

# ==============================
# EXTRAÇÃO
# ==============================

print("Extraindo arquivo...")

with zipfile.ZipFile(ZIP_PATH, 'r') as zip_ref:
    zip_ref.extractall(EXTRACT_PATH)

print("Extração concluída.")

# ==============================
# IDENTIFICAR CSV CORRETO
# ==============================

csv_files = [
    f for f in os.listdir(EXTRACT_PATH)
    if "DENGBR25" in f and f.endswith(".csv")
]

print("Arquivos encontrados:", csv_files)

if not csv_files:
    raise Exception("Nenhum CSV encontrado!")

csv_path = os.path.join(EXTRACT_PATH, csv_files[0])

print(f"Arquivo CSV selecionado: {csv_path}")

# ==============================
# PROCESSAMENTO EM CHUNKS
# ==============================

print("Processando dados...")

chunks = pd.read_csv(
    csv_path,
    sep=",",
    encoding="latin1",
    usecols=COLUNAS,
    dtype=str,
    chunksize=CHUNKSIZE
)

parquet_writer = None
total_linhas = 0

for i, chunk in enumerate(chunks):
    print(f"\nChunk {i+1} - linhas: {len(chunk)}")

    total_linhas += len(chunk)

    if chunk.empty:
        continue

    # converter para tabela PyArrow
    table = pa.Table.from_pandas(chunk)
    print(f"Schema do chunk {i+1}:\n{table.schema}")

    # inicializar writer uma única vez
    if parquet_writer is None:
        parquet_writer = pq.ParquetWriter(PARQUET_PATH, table.schema)

    parquet_writer.write_table(table)

# ==============================
# FINALIZAÇÃO
# ==============================

if parquet_writer:
    parquet_writer.close()

print("\n=================================")
print(f"TOTAL DE LINHAS PROCESSADAS: {total_linhas}")
print(f"Arquivo salvo em: {PARQUET_PATH}")
print("Processo concluído.")
print("=================================")