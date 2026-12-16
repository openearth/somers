# %%
import os
from datetime import time
import pandas as pd
import configparser
import numpy as np
import matplotlib.pyplot as plt
import sys
from pathlib import Path
import matplotlib.pyplot as plt
import matplotlib.dates as mdates


def find_timeseries_data(schema, locationkey):
    """Schema and location can either be derived from well_id or ditch_id"""
    sqlstr = """select tsv.datetime, tsv.scalarvalue, l.name, l.locationkey from {schema}_timeseries.timeseriesvaluesandflags tsv
    join {schema}_timeseries.timeseries t on t.timeserieskey=tsv.timeserieskey
    join {schema}_timeseries.location l on l.locationkey=t.locationkey
    where l.locationkey={locationkey}
    """.format(
        schema=schema, locationkey=locationkey
    )

    with engine.connect() as conn:
        timeseries = pd.read_sql(sqlstr, conn)
    return timeseries


def set_xaxis_datelabels(ax):

    # maj_loc = mdates.MonthLocator(bymonth=np.arange(1, 12, 3))
    maj_loc = mdates.AutoDateLocator(minticks=2, maxticks=7)
    ax.xaxis.set_major_locator(maj_loc)

    # horizontal labels
    ax.xaxis.set_tick_params(rotation=0)

    for label in ax.get_xticklabels():
        label.set_horizontalalignment("center")

    zfmts = ["", "%b\n%Y", "%b", "%b-%d", "%H:%M", "%H:%M"]
    offset_formats = [
        "",
        "%Y",
        "%b %Y",
        "%d %b %Y",
        "%d %b %Y",
        "%d %b %Y %H:%M",
    ]

    maj_fmt = mdates.ConciseDateFormatter(maj_loc, show_offset=False)
    maj_fmt.zero_formats = zfmts
    maj_fmt.offset_formats = offset_formats

    ax.xaxis.set_major_formatter(maj_fmt)
    ax.figure.autofmt_xdate(rotation=0, ha="center")

    # ax.xaxis.set_major_formatter(formatter)
    ax.xaxis.set_minor_locator(mdates.MonthLocator())


def plot_gwlevel_timeseries(
    data,
    title,
    ditch_data,
    ditch_title,
    surface_level,
    ylabel="Waterstand (cm t.o.v. NAP)",
):
    fig, ax = plt.subplots()

    ax.axhline(
        y=surface_level, linestyle="--", color="saddlebrown", label="Maaiveldhoogte"
    )
    ax.plot(data.index, data.values, label=title, color="deepskyblue")
    ax.plot(
        ditch_data.index,
        ditch_data.values,
        label=ditch_title,
        color="darkblue",
        alpha=0.8,
    )

    ax.set_xlim(data.first_valid_index(), data.last_valid_index())
    ax.grid()
    ax.set_ylabel(ylabel)
    ax.set_xlabel("Datum")

    set_xaxis_datelabels(ax)

    ax.legend(loc="lower center", bbox_to_anchor=(0.25, -0.40))

    return fig, ax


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

figdir = Path(
    "p:/11207812-somers-ontwikkeling/3-somers_development/QSOMERS/Dataverzameling 2026/Dataverzameling/timeseries_metadata_ongecontroleerd_2026_1104/"
)

fc = "p:/11207812-somers-ontwikkeling/3-somers_development/QSOMERS/credentials/connection_online_jr.txt"
session, engine = establishconnection(fc)

# %%
sqlstr = text("""select * from metadata_ongecontroleerd.kalibratie""")
with engine.connect() as conn:
    df = pd.read_sql(sqlstr, conn)
# result is df met alle locaties

wells_ids = df["well_id"].to_list()
names = df["name"].to_list()
ditch_ids = df["ditch_id"]
ditch_names = df["ditch_name"]
surface_levels = df["altitude_m_nap"]

source = "bro"
number = 667

timeseries = find_timeseries_data(source, number)

timeseries = timeseries.set_index("datetime")

# bro_1392
# timeseries.loc["2019-02-21 12:00"] = np.nan

# bro_1393
# timeseries.loc["2019-02-21 12:00"] = np.nan

# waterschappen_114
# timeseries.loc["2022-02-21"] = np.nan

# bro_2007
# timeseries.loc["2024-07-11":"2024-07-24"] = np.nan
# timeseries.loc["2025-06-11 11:00":"2025-06-12 07:00"] = np.nan

# bro_2012

# bro_2013
# timeseries.loc["2025-06-16 13:00":"2025-06-16 22:00"] = np.nan

# bro_2014
# timeseries.loc["2025-06-11 13:00":"2025-06-12 07:00"] = np.nan

# bro_2015
# timeseries.loc["2025-06-17 06:00":"2025-06-17 22:00"] = np.nan

# bro_2016
# timeseries.loc["2025-06-11 13:00":"2025-06-12 07:00"] = np.nan
# timeseries.loc["2024-09-03 09:00"] = np.nan

# bro_2022
# timeseries.loc["2025-06-17 07:00":"2025-06-17 22:00"] = np.nan

# bro_2023
# timeseries.loc["2025-06-17 08:00":"2025-06-17 22:00"] = np.nan

# bro_2024
# timeseries.loc["2025-06-16 14:00":"2025-06-16 22:00"] = np.nan

# bro_2025
# timeseries.loc["2022-06-27 09:00":"2022-06-27 16:00"] = np.nan
# timeseries.loc["2022-09-08 10:00":"2022-09-08 17:00"] = np.nan
# timeseries.loc["2023-09-19 21:00": "2024-04-18 22:00"] = np.nan

# bro_2029
# timeseries.loc["2025-06-11 12:00":"2025-06-12 07:00"] = np.nan

# bro_2030
# timeseries.loc["2025-06-11 10:00":"2025-06-12 07:00"] = np.nan

# bro_2031
# timeseries.loc["2025-06-11 12:00":"2025-06-12 07:00"] = np.nan

# bro_2032
# timeseries.loc["2025-06-11 09:00":"2025-06-12 07:00"] = np.nan

# bro_2033
# timeseries.loc["2025-06-17 10:00":"2025-06-17 22:00"] = np.nan
# timeseries.loc["2023-07-10 11:00":"2023-07-10 20:00"] = np.nan

# waterschappen_106
# timeseries.loc["2020-02-23":"2020-02-26"] = np.nan
# timeseries.loc["2020-12-24":"2020-12-25"] = np.nan
# timeseries.loc["2021-10-31":"2021-11-01"] = np.nan
# timeseries.loc["2022-02-20":"2022-02-22"] = np.nan
# timeseries.loc["2023-08-10":"2023-08-15"] = np.nan
# timeseries.loc["2023-11-11":"2023-11-12"] = np.nan
# timeseries.loc["2024-03-01":"2024-03-04"] = np.nan

# waterschappen_105
# timeseries.loc["2024-02-08":"2024-02-09"] = np.nan

# bro 2046
# timeseries.loc["2024-02-07 10:00":"2024-02-07 11:00"] = np.nan

# bro 586
# timeseries.loc["2022-10-12 23:00":"2022-10-19"] = np.nan
# timeseries.loc["2023-09-12 17:00":"2023-10-13"] = np.nan
# timeseries.loc["2024-10-08 5:00":"2024-10-28 18:00"] = np.nan

# waterschappen 114
# timeseries.loc["2022-02-20":"2022-02-22"] = np.nan

# bro_651
# timeseries.loc["2025-06-11 09:00":"2025-06-12 07:00"] = np.nan

# bro_653
# timeseries.loc["2025-06-17 12:00":"2025-06-17 22:00"] = np.nan

# bro_655
# timeseries.loc["2025-06-17 10:00":"2025-06-17 22:00"] = np.nan

# bro_658
# timeseries.loc["2025-06-17 12:00":"2025-06-17 22:00"] = np.nan

# bro_660
# timeseries.loc["2025-06-17 11:00":"2025-06-17 22:00"] = np.nan

# bro_662
# timeseries.loc["2024-09-03 14:00":"2025-09-04"] = np.nan

# bro_663
# timeseries.loc["2025-06-25 13:00"] = np.nan

# bro_664
# timeseries.loc["2025-06-25 13:00"] = np.nan

# bro_665
# timeseries.loc["2024-10-29 08:00"] = np.nan

# bro_667
# timeseries.loc["2025-06-25 13:00"] = np.nan

# bro_682
# timeseries.loc["2023-07-12 00:00":"2023-07-13 10:00"] = np.nan

# bro_783
# timeseries.loc["2018-10-01 13:36:26"] = np.nan
# timeseries.loc["2018-12-11":"2018-12-18"] = np.nan

# waterschappen_1154
# timeseries.loc["2024-07-24 10:00":"2024-07-25"] = np.nan
# timeseries.loc["2023-05-30 17:00":"2023-06-01"] = np.nan

# waterschappen_1155
# timeseries.loc["2024-07-24 11:00"] = np.nan
# timeseries.loc["2023-05-30 14:00"] = np.nan

# waterschappen_1158
# timeseries.loc["2023-03-05 15:00":"2024-07-24 10:00"] = np.nan

# waterschappen_1159
# timeseries.loc["2024-07-24 11:00"] = np.nan
# timeseries.loc["2023-05-30 14:00":"2023-05-31"] = np.nan

# waterschappen_1160
# timeseries.loc["2024-07-24 11:00": "2024-07-24 13:00"] = np.nan
# timeseries.loc["2023-05-30 14:00":"2023-05-31"] = np.nan

# waterschappen_1202
# timeseries.loc["2024-09-06"] = np.nan
# timeseries.loc["2024-06-26"] = np.nan
# timeseries.loc["2024-07-30"] = np.nan
# timeseries.loc["2025-06-17"] = np.nan

# waterschappen 290
# timeseries.loc["2024-01-01":"2024-01-08"] = np.nan
# timeseries.loc["2024-11-28":"2024-11-29"] = np.nan

# waterschappen 1174
# timeseries.loc["2018-06-12 04:00":"2018-06-12 06:00"] = np.nan

# bro 2023
# timeseries.loc["2024-11-18 09:00":"2025-04-17 13:00"] = np.nan

# verwijder meetpunten tijdens droogvallen
# nobv 14
# timeseries.loc["2025-08-10":"2025-09-18"] = np.nan

# verwijder meetpunten tijdens droogvallen
# nobv_15
# timeseries.loc["2025-08-09":"2025-09-16"] = np.nan

# verwijder meetpunten tijdens droogvallen
# nobv_16
# timeseries.loc["2025-07-13":"2025-10-04"] = np.nan

fig, ax = plt.subplots()

ax.plot(
    timeseries.index,
    timeseries["scalarvalue"],
    label=f"{source}_{number}",
    color="deepskyblue",
)

# ax.set_xlim(timeseries.first_valid_index(), timeseries.last_valid_index())
ax.set_xlim(pd.Timestamp("2022-01-01 00:00"), pd.Timestamp("2023-01-01 00:00"))
ax.grid()
ax.set_ylabel("Waterstand (cm t.o.v. NAP)")
ax.set_xlabel("Datum")

# set_xaxis_datelabels(ax)

ax.legend(loc="lower center", bbox_to_anchor=(0.25, -0.40))

plt.show()

# # # testje voor slootpeil Berkenwoude
# timeseries = find_timeseries_data("regiodeal", 4)  # Berkenwoude_sloot
# # timeseries = find_timeseries_data("nobv", 47) #LYD_OP_12
# # timeseries = find_timeseries_data("bro", 1149)
# # timeseries = find_timeseries_data("waterschappen", 137)  # WDOD_SWM_10485S
# # timeseries = find_timeseries_data("bro", 1152)
# # timeseries = find_timeseries_data("waterschappen", 297) # Wetterskip_SWM_MM_SPC_PBS
# # timeseries = find_timeseries_data("waterschappen", 288) # Wetterskip_SWM_GLB_BOR1
# # timeseries = find_timeseries_data("nobv", 38) # ZEG_RF16_14

# print(timeseries)

# regiodeal_wells = [well for well in wells_ids if "regiodeal" in well]

# for i, well_id in enumerate(wells_ids):
#     # for i, well_id in enumerate(regiodeal_wells):
#     print(f"Working on {well_id}")

#     well_origin = well_id.split("_")[0]
#     well_nr = int(well_id.split("_")[1])
#     well_name = names[i]
#     ditch_id = ditch_ids[i]
#     ditch_name = ditch_names[i]
#     ditch_origin = ditch_id.split("_")[0]
#     ditch_nr = int(ditch_id.split("_")[1])
#     surface_level = surface_levels[i]

#     timeseries = find_timeseries_data(well_origin, well_nr)
#     timeseries_ditch = find_timeseries_data(ditch_origin, ditch_nr)

#     timeseries = timeseries.set_index("datetime")
#     timeseries_ditch = timeseries_ditch.set_index("datetime")

#     timeseries = timeseries["scalarvalue"]
#     timeseries_ditch = timeseries_ditch["scalarvalue"]

#     timeseries_ditch = timeseries_ditch.sort_index()
#     timeseries = timeseries.sort_index()

#     # make a simple figure #
#     plot_gwlevel_timeseries(
#         timeseries,
#         title=f"Grondwaterstand - {well_name}",
#         ditch_data=timeseries_ditch,
#         ditch_title=f"Slootpeil - {ditch_name}",
#         surface_level=surface_level,
#     )

#     # plt.show()
#     plt.savefig(
#         figdir.joinpath(f"{well_id}.png"),
#         bbox_inches="tight",
#         dpi=300,
#     )

#     plt.close()

print("Done")

## -- p.id=SWM for slootwatermeetpunt
# %%
