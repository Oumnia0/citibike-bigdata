import pandas as pd
import json
import glob, requests
import pandas as pd

# Charger le CSV
import glob
import pandas as pd

# Charger les 4 fichiers CSV
csv_files = glob.glob("data/*.csv")

df = pd.concat(
    [pd.read_csv(file) for file in csv_files],
    ignore_index=True
)

print("Fichiers trouvés :", len(csv_files))
print("Nombre total de trajets :", len(df))
print("Colonnes disponibles :", df.columns.tolist())

# Charger station_information
with open("data/station_information.json", "r") as f:
    info = json.load(f)

stations = pd.DataFrame(info["data"]["stations"])

# Afficher quelques identifiants
print("CSV :")
print(df["start_station_id"].head(10))

print("\nJSON short_name :")
print(stations["short_name"].head(10))

print("\nJSON station_id :")
print(stations["station_id"].head(10))

csv_ids = set(df["start_station_id"].dropna().astype(str))

short_names = set(stations["short_name"].dropna().astype(str))
station_ids = set(stations["station_id"].dropna().astype(str))

print("Correspondances avec short_name :",
      len(csv_ids & short_names))

print("Correspondances avec station_id :",
      len(csv_ids & station_ids))

df = df.merge(
    stations,
    left_on="start_station_id",
    right_on="short_name",
    how="left"
)

files = glob.glob("data/**/*.csv", recursive=True)
ids = pd.concat(
    pd.read_csv(f, usecols=["start_station_id"], dtype=str) for f in files
)["start_station_id"]

url = "https://gbfs.citibikenyc.com/gbfs/en/station_information.json"
stations = requests.get(url, timeout=30).json()["data"]["stations"]
short_names = {s.get("short_name") for s in stations}

print(f"Trajets sans station de départ : {ids.isna().mean():.2%}")
print(f"Trajets reliés à une station : {ids.isin(short_names).mean():.2%}")