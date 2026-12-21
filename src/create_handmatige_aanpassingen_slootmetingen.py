# %%
import os
import sys
from pathlib import Path

import pandas as pd

# Get the directory of the current script
current_dir = os.path.dirname(os.path.abspath(__file__))

# Construct the path to the root of the project
project_root = os.path.abspath(os.path.join(current_dir, ".."))

# Add the parent directory to the system path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
# Add the project root to the PYTHONPATH
sys.path.append(project_root)

# third party packages
from sqlalchemy import text

from ts_helpers.ts_helpers_waterschappen import establishconnection

fc = "p:/11207812-somers-ontwikkeling/3-somers_development/QSOMERS/credentials/connection_online_jr.txt"
session, engine = establishconnection(fc)

# %%
sqlstr = text("""select * from metadata_ongecontroleerd.kalibratie""")
with engine.connect() as conn:
    df = pd.read_sql(sqlstr, conn)
# result is df met alle locaties

df["source"] = df["well_id"].str.split("_").str[0]

selected_columns = [
    "ditch_id",
    "ditch_name",
]

df_selection = df[selected_columns]

df_uniques_ditches = df_selection.drop_duplicates(subset=["ditch_id"])

outputpath = Path(
    "p:/11207812-somers-ontwikkeling/3-somers_development/QSOMERS/Dataverzameling 2026/handmatige_aanpassingen/handmatige_aanpassingen_slootmetingen_2026_1212.xlsx"
)

df_uniques_ditches.to_excel(outputpath, index=False)

print("Done")

## -- p.id=SWM for slootwatermeetpunt
# %%
