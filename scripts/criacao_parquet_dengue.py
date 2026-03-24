import os
import requests
import zipfile
import pandas as pd

# ==============================
# CONFIGURAÇÕES
# ==============================

URL = "https://s3.sa-east-1.amazonaws.com/ckan.saude.gov.br/SINAN/Dengue/csv/DENGBR25.csv.zip"

ZIP_PATH = "data/raw/DENGBR25.csv.zip"
EXTRACT_PATH = "data/raw/"
PARQUET_PATH = "data/processed/dengue_2025.parquet"

CHUNKSIZE = 100_000

# COLUNAS = [
#     "TP_NOT",        # tipo de notificação
#     "NU_ANO",        # ano notificação
#     "SG_UF_NOT",     # UF notificação
#     "id_municip",    # município notificação
#     "dt_sin_pri",
#     "ano_nasc",   # ano nascimento
#     "NU_IDADE_N",    # idade
#     "CS_SEXO",       # sexo
#     "CS_GESTANT",    # gestante
#     "CS_RACA",       # raça/cor
#     "CS_ESCOL_N",    # escolaridade
#     "id_pais",
#     "CS_OCUPA_N",    # ocupação
#     "CLASSI_FIN",    # classificação final
#     "tpautocto",      # autóctone
#     "coufinf",     # UF infecção
#     "copaisinf",       # país infecção
#     "comuninf",   # município infecção
#     "EVOLUCAO"       # evolução
# ]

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
    'ID_OCUPA_N',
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

# df_preview = pd.read_csv(
#     csv_path,
#     sep=",",
#     encoding="latin1",
#     nrows=5
# )

# print(df_preview.columns.tolist())


print("Processando dados...")

chunks = pd.read_csv(
    csv_path,
    sep=",",
    encoding="latin1",
    usecols=COLUNAS,
    chunksize=CHUNKSIZE
)

df_list = []

for i, chunk in enumerate(chunks):
    print(f"Chunk {i+1}")

    # ==========================
    # FILTROS (SUAS REGRAS)
    # ==========================

    # tipo notificação = 2 (individual)
    chunk = chunk[chunk["TP_NOT"] == 2]

    # classificação final = 1
    chunk = chunk[chunk["CLASSI_FIN"] == 1]

    # autóctone = 1 ou 2
    chunk = chunk[chunk["TPAUTOCTO"].isin([1, 2])]

    # evolução = óbito por dengue
    chunk = chunk[chunk["EVOLUCAO"] == 2]

    df_list.append(chunk)

# ==============================
# CONSOLIDAÇÃO
# ==============================

df_final = pd.concat(df_list, ignore_index=True)

print("Dados consolidados.")

# ==============================
# SALVAR PARQUET
# ==============================

print("Salvando em Parquet...")

df_final.to_parquet(PARQUET_PATH, index=False)

print(f"Arquivo salvo em: {PARQUET_PATH}")

print("Processo concluído.")