
import pandas as pd
from pathlib import Path

# Project paths
BASE_DIR = Path(__file__).resolve().parent.parent

RAW_FILE = BASE_DIR / "data" / "raw" / "Crime_Raw_Data.csv"
REPORT_FILE = BASE_DIR / "reports" / "raw_report.txt"

# Read raw dataset
df = pd.read_csv(RAW_FILE)

# Generate report
report = []

report.append("========== CRIME DATA RAW REPORT ==========")
report.append(f"File Name: {RAW_FILE.name}")
report.append(f"Total Rows: {df.shape[0]}")
report.append(f"Total Columns: {df.shape[1]}")

report.append("\n========== COLUMN NAMES ==========")
report.append(str(df.columns.tolist()))

report.append("\n========== DATA TYPES ==========")
report.append(str(df.dtypes))

report.append("\n========== NULL VALUES ==========")
report.append(str(df.isnull().sum()))

report.append("\n========== DUPLICATE RECORDS ==========")
report.append(str(df.duplicated().sum()))

report.append("\n========== STATISTICAL SUMMARY ==========")
report.append(str(df.describe(include="all")))

# Create reports folder if missing
REPORT_FILE.parent.mkdir(parents=True, exist_ok=True)

# Save report
REPORT_FILE.write_text(
    "\n".join(report),
    encoding="utf-8"
)

print("Raw report generated successfully!")
print(f"Report saved at: {REPORT_FILE}")
