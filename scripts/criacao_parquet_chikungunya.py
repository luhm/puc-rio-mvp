import os
import requests
import zipfile
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# ==============================
# CONFIGURAÇÕES
# ==============================

URL = "https://s3.sa-east-1.amazonaws.com/ckan.saude.gov.br/SINAN/Chikungunya/csv/CHIKBR25.csv.zip"

ZIP_PATH = "data/raw/CHIKBR25.csv.zip"
EXTRACT_PATH = "data/raw/"
PARQUET_PATH = "data/processed/chikungunya_2025.parquet"

CHUNKSIZE = 100_000

COLUNAS = [
    'TP_NOT',
    'NU_ANO',
    'SG_UF_NOT',
    'ID_MUNICIP',
    'DT_SIN_PRI',
    'ANO_NASC',
    'NU_IDADE_N',
    'CS_SEXO',
    'CS_GESTANT',
    'CS_RACA',
    'CS_ESCOL_N',
    'ID_PAIS',
    'CLASSI_FIN',
    'TPAUTOCTO',
    'COUFINF',
    'COPAISINF',
    'COMUNINF',
    'EVOLUCAO'
]

# ==============================
# PASTAS
# ==============================

os.makedirs("data/raw", exist_ok=True)
os.makedirs("data/processed", exist_ok=True)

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
# EXTRAÇÃO
# ==============================

print("Extraindo arquivo...")

with zipfile.ZipFile(ZIP_PATH, 'r') as zip_ref:
    zip_ref.extractall(EXTRACT_PATH)

print("Extração concluída.")

# ==============================
# IDENTIFICAR CSV
# ==============================

csv_files = [f for f in os.listdir(EXTRACT_PATH) if f.endswith(".csv")]
csv_path = os.path.join(EXTRACT_PATH, csv_files[0])

print(f"Arquivo CSV encontrado: {csv_path}")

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

for i, chunk in enumerate(chunks):
    print(f"\nChunk {i+1}")
    print("Antes do filtro:", len(chunk))

    # ==========================
    # FILTRO: ÓBITO POR DENGUE
    # ==========================
    chunk = chunk[chunk["EVOLUCAO"] == "2"]

    print("Após EVOLUCAO:", len(chunk))

    # pular chunk vazio (importante para performance)
    if chunk.empty:
        continue

    # converter para tabela PyArrow
    table = pa.Table.from_pandas(chunk)

    # inicializar writer
    if parquet_writer is None:
        parquet_writer = pq.ParquetWriter(PARQUET_PATH, table.schema)

    parquet_writer.write_table(table)

# ==============================
# FINALIZAÇÃO
# ==============================

if parquet_writer:
    parquet_writer.close()

print(f"\nArquivo salvo em: {PARQUET_PATH}")
print("Processo concluído.")