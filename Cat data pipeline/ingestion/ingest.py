
from pyspark import pipelines as dp
import gspread
from unidecode import unidecode
from google.oauth2.service_account import Credentials

# Google Sheets authentication
SERVICE_ACCOUNT_FILE = '/Workspace/Users/jpaulosresende@gmail.com/automacaosantuario-14e1c6352c52.json'
SCOPES = [
    'https://www.googleapis.com/auth/spreadsheets',
    'https://www.googleapis.com/auth/drive'
]
creds = Credentials.from_service_account_file(
    SERVICE_ACCOUNT_FILE,
    scopes=SCOPES
)
gc = gspread.authorize(creds)

# Read data from Google Sheets
SPREADSHEET_NAME = "Registros"
WORKSHEET_NAME = "Contatos Pós Adoção"
sheet = gc.open(SPREADSHEET_NAME)
worksheet = sheet.worksheet(WORKSHEET_NAME)
records = worksheet.get_all_records()

# Create Spark DataFrame
df_contatos = spark.createDataFrame(records)

def clean_col(col):
    col = unidecode(col)  # Remove accents
    col = col.lower()  # Convert to lowercase
    col = col.replace(' ', '_')  # Replace spaces with underscores
    col = ''.join(c for c in col if c.isalnum() or c == '_')  # Remove special characters
    return col

# Apply to all columns
new_columns = [clean_col(col) for col in df_contatos.columns]
for old, new in zip(df_contatos.columns, new_columns):
    df_contatos = df_contatos.withColumnRenamed(old, new)

# Define as a materialized view for pipeline ingestion
@dp.table(
    name="contatos_pos_adocao_raw",
    comment="Raw data ingested from Google Sheets"
)
def contatos_pos_adocao_raw():
    return df_contatos