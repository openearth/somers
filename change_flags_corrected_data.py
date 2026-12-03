# aim is to overwrite harvested data with expert judgement data for each record and each
# column
#%%
import os
import pandas as pd
import geopandas as gpd
from sqlalchemy import text, create_engine
from sqlalchemy.orm import sessionmaker
from shapely import wkb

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
# %% #file inladen als de kalibratieset
file = pd.read_excel(r"p:\11207812-somers-ontwikkeling\3-somers_development\QSOMERS\Dataverzameling 2026\handmatige_aanpassingen\handmatige_aanpassingen_2026_updated_20261125.xlsx",
                     sheet_name = 'handmatige_aanpassingen',
                     index_col=False)
file = file[file['selection'].isin(['yes'])]
file["geometry"] = file["geometry"].apply(
    lambda x: wkb.loads(x, hex=True) if x is not None else None
)
file = gpd.GeoDataFrame(
    file,
    geometry="geometry",
    crs="EPSG:28992"
)
#%%
file.to_postgis(schema = 'metadata_gecontroleerd', name = 'kalibratie', if_exists='replace', con = engine, index=False)
#kalibratieset uit db ophalen en die gebruiken om de flags aan te passen
#functie schrijven om de flags per schema aan te passen
# %%
def find_timeseries_data(schema, locationkey):
    """Schema and location can either be derived from well_id or ditch_id"""
    sqlstr = """select tsv.datetime, tsv.scalarvalue, l.name, l.locationkey, tsv.flags from {schema}_timeseries.timeseriesvaluesandflags tsv
    join {schema}_timeseries.timeseries t on t.timeserieskey=tsv.timeserieskey
    join {schema}_timeseries.flags f on f.flagkey=tsv.flags
    join {schema}_timeseries.location l on l.locationkey=t.locationkey
    where l.locationkey={locationkey} and tsv.flags=1
    """.format(
        schema=schema, locationkey=locationkey
    )

    with engine.connect() as conn:
        timeseries = pd.read_sql(sqlstr, conn)
    return timeseries

if file['skip_dates'].str.contains(',').any():
    file = file.assign(skip_dates=file['skip_dates'].str.split(',')).explode('skip_dates')
    file['skip_dates'] = file['skip_dates'].str.strip()

#alter flags table -? assign flag 0 is incorrect
#assign function to alter table depending on column
# columns to change
columns_well_id= ['adjusted_start_date',
       'adjusted_end_date', 'skip_dates'] #-> well_id
columns_ditchid = ['skip_dates_ditch'] #-> ditch_id


# %%
x = find_timeseries_data('bro', 1034)
print(x)