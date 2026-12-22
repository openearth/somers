# aim is to overwrite harvested data with expert judgement data for each record and each
# column
#%%
import os
import sys

import pandas as pd
import geopandas as gpd
from sqlalchemy import select, text, create_engine
from sqlalchemy.orm import sessionmaker
from shapely import wkb
env = sys.prefix

# Add Conda DLL directory
dll_path = os.path.join(env, "Library", "bin")

dll_handle = os.add_dll_directory(dll_path)

# Prioritize Conda libraries on PATH
os.environ["PATH"] = (
    dll_path + os.pathsep +
    os.environ["PATH"]
)

print("Python environment:", env)
print("DLL directory:", dll_path)

#%% Establish connection - avoid importing from ts_helpers to prevent geoalchemy2 crash
local = False
if local:
    cf = r"C:\projecten\groundwater\config_local_qsomers.txt"
else:
    cf = r"C:\projecten\groundwater\config_online_qsomers.txt"

# Define connection helper inline to avoid problematic imports
def establishconnection(fc):
    f = open(fc)
    engine = create_engine(f.read(), echo=False)
    f.close()
    Session = sessionmaker(bind=engine)
    session = Session()
    session.rollback()
    return session, engine

session, engine = establishconnection(cf)

# Now safe to import db_helpers functions
from db_helpers import preptable, tablesetup, create_location_metadatatable
from ts_helpers.ts_helpers import sflag

#globals
update_metadata = 'no' # set to 'yes' to update metadata_gecontroleerd.kalibratie
sloot_path = r"p:\11207812-somers-ontwikkeling\3-somers_development\QSOMERS\Dataverzameling 2026\handmatige_aanpassingen\handmatige_aanpassingen_slootmetingen_20261212.xlsx"
final_gwm = r"p:\11207812-somers-ontwikkeling\3-somers_development\QSOMERS\Dataverzameling 2026\handmatige_aanpassingen\handmatige_aanpassingen_20261216_with_extra_hdsr_wells.xlsx"
date = pd.Timestamp.today().strftime('%Y-%m-%d')

# %% #file inladen als de kalibratieset
def update_metadata_gecontroleerd(file_path, tablename, sheetname=None):
    if isinstance(file_path, pd.DataFrame):
        file = file_path.copy()
    else:
        file = pd.read_excel(
            file_path,
            sheet_name=sheetname,
            index_col=False
        )

    if 'selection' in file.columns:
        file = file[file['selection'].isin(['yes'])]

    if 'geometry' in file.columns:
        if not isinstance(file, gpd.GeoDataFrame):
            def parse_geometry(value):
                if value is None:
                    return None
                if isinstance(value, str):
                    return wkb.loads(value, hex=True)
                if isinstance(value, (bytes, bytearray)):
                    return wkb.loads(bytes(value))
                return value

            file['geometry'] = file['geometry'].apply(parse_geometry)
            file = gpd.GeoDataFrame(file, geometry='geometry', crs='EPSG:28992')

    with engine.begin() as conn:
        table_exists = conn.execute(
            text(f"SELECT to_regclass('metadata_gecontroleerd.{tablename}')")
        ).scalar() is not None
        if table_exists:
            old_table_exists = conn.execute(
                text(f"SELECT to_regclass('metadata_gecontroleerd.{tablename}_{date}')")
            ).scalar() is not None
            if old_table_exists:
                raise RuntimeError(
                    f"metadata_gecontroleerd.{tablename}_{date} already exists; "
                    f"archive it before updating {tablename}"
                )
            conn.execute(text(
                f"ALTER TABLE metadata_gecontroleerd.{tablename} "
                f"RENAME TO {tablename}_{date}"
            ))

    if isinstance(file, gpd.GeoDataFrame):
        file.to_postgis(
            schema='metadata_gecontroleerd',
            name=tablename,
            if_exists='fail',
            con=engine,
            index=False
        )
    else:
        file.to_sql(
            name=tablename,
            schema='metadata_gecontroleerd',
            if_exists='fail',
            con=engine,
            index=False
        )
    print('metadata updated')

if update_metadata == 'yes':
    update_metadata_gecontroleerd(final_gwm, 'kalibratie_gwm', 'handmatige_aanpassingen') 
    update_metadata_gecontroleerd(sloot_path, 'kalibratie_swm', 'Sheet1') 

def add_incorrect_measurement_flag(gwm):
    """Add flag 999 to each GWM timeseries schema when explicitly activated."""
    for schema in gwm['schema'].unique():
        print(schema)
        # Schema names are database identifiers, so quote them and use bound values.
        schema_name = f'{schema}_timeseries'.replace('"', '""')
        session.execute(text(
            f'''INSERT INTO "{schema_name}".flags (flagkey, id, name)
            VALUES (:flagkey, :id, :name)
            ON CONFLICT (flagkey) DO NOTHING'''
        ), {
            'flagkey': 999,
            'id': 'Foute meting',
            'name': 'Fout meting verwijder uit analyse'
        })

    session.commit()


# Activate only when the flag entry needs to be added to the flag tables:
# add_incorrect_measurement_flag(gwm)
#%% only update if something has been changed -> move the old one to handmatige aanpassingen 
#write if statement to archive older version of kalibratiedataset 
#kalibratieset uit db ophalen en die gebruiken om de flags aan te passen
#functie schrijven om de flags per schema aan te passen

def load_gwm_gecontroleerd():
    """fetch GWM data needed to change timeseries information"""
    sqlstr = """select well_id,start_date, end_date, adjusted_start_date, adjusted_end_date, skip_dates from metadata_gecontroleerd.kalibratie_gwm"""

    with engine.connect() as conn:
        gwm = pd.read_sql(sqlstr, conn)

    gwm = gwm.apply(lambda x: x.str.replace('[', '' ) if x.name in ['adjusted_start_date', 'adjusted_end_date', 'skip_dates'] else x)
    gwm = gwm.apply(lambda x: x.str.replace(']', '' ) if x.name in ['adjusted_start_date', 'adjusted_end_date', 'skip_dates'] else x)
    return gwm

def load_swm_gecontroleerd():
    """fetch SWM data needed to change timeseries information"""
    sqlstr = """select ditch_id, skip_dates from metadata_gecontroleerd.kalibratie_swm"""

    with engine.connect() as conn:
        swm = pd.read_sql(sqlstr, conn)
    swm = swm.apply(lambda x: x.str.replace('[', '' ) if x.name in ['skip_dates'] else x)
    swm = swm.apply(lambda x: x.str.replace(']', '' ) if x.name in ['skip_dates'] else x)

    return swm

#alter flags table -? assign flag 999 is incorrect
#assign function to alter table depending on column
# columns to change

gwm = load_gwm_gecontroleerd()
swm = load_swm_gecontroleerd()

if gwm['skip_dates'].str.contains(',').any():
    gwm= gwm.assign(skip_dates=gwm['skip_dates'].str.split(',')).explode('skip_dates')
    gwm['skip_dates'] = gwm['skip_dates'].str.strip()

if swm['skip_dates'].str.contains(',').any():
    swm= swm.assign(skip_dates=swm['skip_dates'].str.split(',')).explode('skip_dates')
    swm['skip_dates'] = swm['skip_dates'].str.strip()
#%%

gwm['schema'] = gwm['well_id'].str.split('_').str[0]
gwm['id'] = gwm['well_id'].str.split('_').str[1]

swm['schema'] = swm['ditch_id'].str.split('_').str[0]
swm['id'] = swm['ditch_id'].str.split('_').str[1]

#update the tflags in the timeseries based on kalibratie tabel

for schema in gwm['schema'].unique():
    schema_gwm = gwm[gwm['schema'] == schema]
    schema_gwm = schema_gwm.dropna(subset=['skip_dates'])
    too_many_parts = schema_gwm['skip_dates'].str.split(':').str.len() > 2
    if too_many_parts.any():
        print(
            f"Skipping GWM rows with more than two skip-date parts in {schema}:\n"
            f"{schema_gwm.loc[too_many_parts, ['well_id', 'skip_dates']].to_string(index=False)}"
        )
        schema_other = schema_gwm.loc[~too_many_parts].copy()
    schema_gwm['skip_dates_start'] = schema_gwm['skip_dates'].str.split(':').str[0]
    schema_gwm['skip_dates_end'] = schema_gwm['skip_dates'].str.split(':').str[1]
    if schema_gwm['skip_dates_end'].isna().any():
        schema_gwm['skip_dates_end'] = schema_gwm['skip_dates_start']

    schema_gwm['skip_dates_start'] = pd.to_datetime(
        schema_gwm['skip_dates_start'].str.strip() + ' 00:00',
        format='%Y-%m-%d %H:%M',
        errors='coerce'
    )

    schema_gwm['skip_dates_end'] = pd.to_datetime(
        schema_gwm['skip_dates_end'].str.strip() + ' 23:00',
        format='%Y-%m-%d %H:%M',
        errors='coerce'
    )

    for _, row in schema_gwm.iterrows():
        well_id = row['id']
        skip_dates_start = row['skip_dates_start']
        skip_dates_end = row['skip_dates_end']
        schema_name = f'{schema}_timeseries'.replace('"', '""')

        if pd.notna(skip_dates_start) and pd.notna(skip_dates_end):
            session.execute(text(
                f'''UPDATE "{schema_name}".timeseriesvaluesandflags AS tsv
                SET flags = :flags
                FROM "{schema_name}".timeseries AS t
                JOIN "{schema_name}".location AS l
                  ON l.locationkey = t.locationkey
                WHERE tsv.timeserieskey = t.timeserieskey
                  AND l.locationkey = :id
                  AND tsv.datetime >= :start_datetime
                  AND tsv.datetime <= :end_datetime'''
            ), {
                'flags': 999,
                'id': int(well_id),
                'start_datetime': skip_dates_start,
                'end_datetime': skip_dates_end
            })

session.commit()
# %% start at the adjusted start date, meaning that the period of start_date and adjusted_start_date needs to be set to  999
for schema in gwm['schema'].unique():
    schema_gwm = gwm[gwm['schema'] == schema]
    schema_gwm = schema_gwm.dropna(subset=['adjusted_start_date'])
    schema_gwm['start_date'] = pd.to_datetime(schema_gwm['start_date'])
    schema_gwm['adjusted_start_date'] = pd.to_datetime(schema_gwm['adjusted_start_date'].str.strip() + ' 00:00', format='%Y-%m-%d %H:%M', errors='coerce')
    for _, row in schema_gwm.iterrows():
        well_id = row['id']
        start_datetime = row['start_date']
        end_datetime = row['adjusted_start_date']
        schema_name = f'{schema}_timeseries'.replace('"', '""')

        if pd.notna(start_datetime) and pd.notna(end_datetime):
            session.execute(text(
                f'''UPDATE "{schema_name}".timeseriesvaluesandflags AS tsv
                SET flags = :flags
                FROM "{schema_name}".timeseries AS t
                JOIN "{schema_name}".location AS l
                  ON l.locationkey = t.locationkey
                WHERE tsv.timeserieskey = t.timeserieskey
                  AND l.locationkey = :id
                  AND tsv.datetime >= :start_datetime
                  AND tsv.datetime <= :end_datetime'''
            ), {
                'flags': 999,
                'id': int(well_id),
                'start_datetime': start_datetime,
                'end_datetime': end_datetime
            })
    session.commit()

# %%
# %% for the adjusted end date, meaning that the period of adjusted_end_date and end_date needs to be set to  999
for schema in gwm['schema'].unique():
    schema_gwm = gwm[gwm['schema'] == schema]
    schema_gwm = schema_gwm.dropna(subset=['adjusted_end_date'])
    schema_gwm['adjusted_end_date'] = pd.to_datetime(schema_gwm['adjusted_end_date'].str.strip() + ' 00:00', format='%Y-%m-%d %H:%M', errors='coerce')
    schema_gwm['end_date'] = pd.to_datetime(schema_gwm['adjusted_end_date'])
    for _, row in schema_gwm.iterrows():
        well_id = row['id']
        start_datetime = row['adjusted_end_date']
        print(start_datetime)
        end_datetime = row['end_date']
        print(end_datetime)
        schema_name = f'{schema}_timeseries'.replace('"', '""')

        if pd.notna(start_datetime) and pd.notna(end_datetime):
            session.execute(text(
                f'''UPDATE "{schema_name}".timeseriesvaluesandflags AS tsv
                SET flags = :flags
                FROM "{schema_name}".timeseries AS t
                JOIN "{schema_name}".location AS l
                  ON l.locationkey = t.locationkey
                WHERE tsv.timeserieskey = t.timeserieskey
                  AND l.locationkey = :id
                  AND tsv.datetime >= :start_datetime
                  AND tsv.datetime <= :end_datetime'''
            ), {
                'flags': 999,
                'id': int(well_id),
                'start_datetime': start_datetime,
                'end_datetime': end_datetime
            })
    session.commit()
# %%
#change skip_dates column in the swm set 
for schema in swm['schema'].unique():
    schema_swm = swm[swm['schema'] == schema]
    schema_swm = schema_swm.dropna(subset=['skip_dates'])
    too_many_parts = schema_swm['skip_dates'].str.split(':').str.len() > 2
    if too_many_parts.any():
        print(
            f"Skipping SWM rows with more than two skip-date parts in {schema}:\n"
            f"{schema_swm.loc[too_many_parts, ['id', 'skip_dates']].to_string(index=False)}"
        )
        schema_other = schema_swm.loc[~too_many_parts].copy()
    schema_swm['skip_dates_start'] = schema_swm['skip_dates'].str.split(':').str[0]
    schema_swm['skip_dates_end'] = schema_swm['skip_dates'].str.split(':').str[1]
    if schema_swm['skip_dates_end'].isna().any():
        schema_swm['skip_dates_end'] = schema_swm['skip_dates_start']
    
        schema_swm['skip_dates_start'] = pd.to_datetime(
            schema_swm['skip_dates_start'].str.strip() + ' 00:00',
            format='%Y-%m-%d %H:%M',
            errors='coerce'
        )
    
        schema_swm['skip_dates_end'] = pd.to_datetime(
            schema_swm['skip_dates_end'].str.strip() + ' 23:00',
            format='%Y-%m-%d %H:%M',
            errors='coerce'
        )

    for _, row in schema_swm.iterrows():
        ditch_id = row['id']
        skip_dates_start = row['skip_dates_start']
        skip_dates_end = row['skip_dates_end']
        schema_name = f'{schema}_timeseries'.replace('"', '""')

        if pd.notna(skip_dates_start) and pd.notna(skip_dates_end):
            session.execute(text(
                f'''UPDATE "{schema_name}".timeseriesvaluesandflags AS tsv
                SET flags = :flags
                FROM "{schema_name}".timeseries AS t
                JOIN "{schema_name}".location AS l
                  ON l.locationkey = t.locationkey
                WHERE tsv.timeserieskey = t.timeserieskey
                  AND l.locationkey = :id
                  AND tsv.datetime >= :start_datetime
                  AND tsv.datetime <= :end_datetime'''
            ), {
                'flags': 999,
                'id': int(ditch_id),
                'start_datetime': row['skip_dates_start'],
                'end_datetime': row['skip_dates_end']
            })
    session.commit()