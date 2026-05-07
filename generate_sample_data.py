"""
============================================================
📦 GENERATE SAMPLE DATA
============================================================
สร้างข้อมูลจำลองสำหรับทดสอบ Pipeline
ไม่ต้องดาวน์โหลดจาก Kaggle

วิธีรัน: python generate_sample_data.py
============================================================
"""
import os
import csv
import random
import sys

# ──── Paths ────
BASE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE, "data")
RAW_ML = os.path.join(DATA_DIR, "raw", "movielens")
RAW_TMDB = os.path.join(DATA_DIR, "raw", "tmdb")
RAW_NF = os.path.join(DATA_DIR, "raw", "netflix")

# สร้างโฟลเดอร์
for d in [RAW_ML, RAW_TMDB, RAW_NF]:
    os.makedirs(d, exist_ok=True)

random.seed(42)

# ╔══════════════════════════════════════════╗
# ║  1. MovieLens: movies.csv               ║
# ╚══════════════════════════════════════════╝
print("🎬 Generating MovieLens movies.csv ...")

MOVIE_TITLES = [
    "Toy Story", "Jumanji", "Grumpier Old Men", "Waiting to Exhale",
    "Father of the Bride Part II", "Heat", "Sabrina", "Tom and Huck",
    "Sudden Death", "GoldenEye", "The American President", "Dracula",
    "Balto", "Nixon", "Cutthroat Island", "Casino", "Sense and Sensibility",
    "Four Rooms", "Ace Ventura", "Money Train", "Get Shorty", "Copycat",
    "Assassins", "Powder", "Leaving Las Vegas", "Othello", "Now and Then",
    "Persuasion", "City of Angels", "Dangerous Minds", "Twelve Monkeys",
    "The Usual Suspects", "Mighty Aphrodite", "Lamerica", "Babe",
    "Dead Man Walking", "It Takes Two", "Clueless", "Cry the Beloved Country",
    "Richard III", "Dead Presidents", "Restoration", "Mortal Kombat",
    "To Die For", "How to Make an American Quilt", "Seven", "Pocahontas",
    "When Night Is Falling", "The Postman", "Desperado",
    "The Shawshank Redemption", "The Godfather", "The Dark Knight",
    "Pulp Fiction", "Schindler's List", "The Lord of the Rings",
    "Fight Club", "Forrest Gump", "Inception", "The Matrix",
    "Goodfellas", "Interstellar", "The Silence of the Lambs",
    "Se7en", "The Green Mile", "The Prestige", "Memento", "Gladiator",
    "The Departed", "Whiplash", "Django Unchained", "The Lion King",
    "WALL-E", "Up", "Finding Nemo", "Coco", "Inside Out", "Ratatouille",
    "Monsters Inc", "Spirited Away", "Princess Mononoke",
    "My Neighbor Totoro", "Parasite", "Train to Busan",
    "Amélie", "Cinema Paradiso", "Life Is Beautiful", "City of God",
    "Pan's Labyrinth", "The Intouchables", "Hero", "Crouching Tiger",
    "Titanic", "Avatar", "Frozen", "Moana", "Zootopia",
    "The Avengers", "Iron Man", "Spider-Man", "Black Panther", "Joker",
]

GENRES_POOL = [
    "Action", "Adventure", "Animation", "Children", "Comedy", "Crime",
    "Documentary", "Drama", "Fantasy", "Film-Noir", "Horror", "Musical",
    "Mystery", "Romance", "Sci-Fi", "Thriller", "War", "Western"
]

movies = []
for i in range(1, 501):  # 500 หนัง
    title_base = MOVIE_TITLES[i % len(MOVIE_TITLES)]
    year = random.randint(1990, 2023)
    title = f"{title_base} ({year})"
    n_genres = random.randint(1, 4)
    genres = "|".join(random.sample(GENRES_POOL, n_genres))
    movies.append((i, title, genres))

with open(os.path.join(RAW_ML, "movies.csv"), "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["movieId", "title", "genres"])
    w.writerows(movies)

print(f"   ✅ movies.csv → {len(movies)} movies")

# ╔══════════════════════════════════════════╗
# ║  2. MovieLens: ratings.csv              ║
# ╚══════════════════════════════════════════╝
print("⭐ Generating MovieLens ratings.csv ...")

NUM_USERS = 5000
NUM_RATINGS = 100000  # 100K ratings
RATING_VALUES = [0.5, 1.0, 1.5, 2.0, 2.5, 3.0, 3.5, 4.0, 4.5, 5.0]

movie_ids = [m[0] for m in movies]
base_ts = 946684800  # 2000-01-01

with open(os.path.join(RAW_ML, "ratings.csv"), "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["userId", "movieId", "rating", "timestamp"])
    for _ in range(NUM_RATINGS):
        uid = random.randint(1, NUM_USERS)
        mid = random.choice(movie_ids)
        rating = random.choice(RATING_VALUES)
        ts = base_ts + random.randint(0, 700000000)  # ~22 ปี
        w.writerow([uid, mid, rating, ts])

print(f"   ✅ ratings.csv → {NUM_RATINGS:,} ratings, {NUM_USERS:,} users")

# ╔══════════════════════════════════════════╗
# ║  3. MovieLens: tags.csv                 ║
# ╚══════════════════════════════════════════╝
print("🏷️  Generating MovieLens tags.csv ...")

TAGS_POOL = [
    "funny", "dark comedy", "sci-fi", "classic", "great soundtrack",
    "twist ending", "visually stunning", "overrated", "underrated",
    "based on book", "feel good", "mind bending", "emotional",
    "action packed", "slow burn", "masterpiece", "must see",
    "cult classic", "great acting", "award winning", "boring",
    "predictable", "thought provoking", "inspiring", "atmospheric",
]

NUM_TAGS = 5000

with open(os.path.join(RAW_ML, "tags.csv"), "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["userId", "movieId", "tag", "timestamp"])
    for _ in range(NUM_TAGS):
        uid = random.randint(1, NUM_USERS)
        mid = random.choice(movie_ids)
        tag = random.choice(TAGS_POOL)
        ts = base_ts + random.randint(0, 700000000)
        w.writerow([uid, mid, tag, ts])

print(f"   ✅ tags.csv → {NUM_TAGS:,} tags")

# ╔══════════════════════════════════════════╗
# ║  4. TMDB: tmdb_movies.csv               ║
# ╚══════════════════════════════════════════╝
print("🎥 Generating TMDB tmdb_movies.csv ...")

LANGUAGES = ["en", "ja", "ko", "fr", "es", "de", "th", "zh"]
STATUSES = ["Released", "Released", "Released", "Post Production"]

with open(os.path.join(RAW_TMDB, "tmdb_movies.csv"), "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow([
        "id", "title", "vote_average", "vote_count", "status",
        "release_date", "revenue", "runtime", "budget",
        "original_language", "original_title", "overview",
        "popularity", "genres", "production_companies",
        "production_countries", "spoken_languages", "keywords"
    ])

    for i in range(1, 301):  # 300 หนัง
        title_base = MOVIE_TITLES[i % len(MOVIE_TITLES)]
        vote_avg = round(random.uniform(4.0, 9.0), 1)
        vote_count = random.randint(50, 20000)
        status = random.choice(STATUSES)
        year = random.randint(1990, 2023)
        month = random.randint(1, 12)
        day = random.randint(1, 28)
        release = f"{year}-{month:02d}-{day:02d}"
        revenue = random.randint(0, 800_000_000)
        runtime = random.randint(80, 200)
        budget = random.randint(1_000_000, 200_000_000)
        lang = random.choice(LANGUAGES)
        overview = f"A compelling story about {title_base.lower()} that captivates audiences worldwide."
        popularity = round(random.uniform(1.0, 500.0), 2)
        genres_json = f'[{{"id": {random.randint(1,20)}, "name": "{random.choice(GENRES_POOL)}"}}]'
        companies = f'[{{"id": {random.randint(1,1000)}, "name": "Studio {i}"}}]'
        countries = '[{"iso_3166_1": "US", "name": "United States"}]'
        languages = '[{"iso_639_1": "en", "name": "English"}]'
        keywords = f'[{{"id": {random.randint(1,5000)}, "name": "{random.choice(TAGS_POOL)}"}}]'

        w.writerow([
            i, title_base, vote_avg, vote_count, status,
            release, revenue, runtime, budget,
            lang, title_base, overview,
            popularity, genres_json, companies,
            countries, languages, keywords
        ])

print(f"   ✅ tmdb_movies.csv → 300 movies")

# ╔══════════════════════════════════════════╗
# ║  5. Netflix: combined_data_1.txt        ║
# ╚══════════════════════════════════════════╝
print("📺 Generating Netflix combined_data_1.txt ...")

NUM_NF_MOVIES = 200
NUM_NF_RATINGS_PER_MOVIE = 50

with open(os.path.join(RAW_NF, "combined_data_1.txt"), "w", encoding="utf-8") as f:
    for mid in range(1, NUM_NF_MOVIES + 1):
        f.write(f"{mid}:\n")
        for _ in range(random.randint(20, NUM_NF_RATINGS_PER_MOVIE)):
            uid = random.randint(1, 10000)
            rating = random.randint(1, 5)
            year = random.randint(2000, 2005)
            month = random.randint(1, 12)
            day = random.randint(1, 28)
            date = f"{year}-{month:02d}-{day:02d}"
            f.write(f"{uid},{rating},{date}\n")

total_nf = NUM_NF_MOVIES * 35  # ประมาณ
print(f"   ✅ combined_data_1.txt → ~{total_nf:,} ratings, {NUM_NF_MOVIES} movies")

# ╔══════════════════════════════════════════╗
# ║  DONE                                   ║
# ╚══════════════════════════════════════════╝
print("\n" + "=" * 60)
print("🎉 SAMPLE DATA GENERATED SUCCESSFULLY!")
print("=" * 60)
print(f"   📂 MovieLens → {RAW_ML}")
print(f"      - ratings.csv  ({NUM_RATINGS:,} ratings)")
print(f"      - movies.csv   ({len(movies)} movies)")
print(f"      - tags.csv     ({NUM_TAGS:,} tags)")
print(f"   📂 TMDB      → {RAW_TMDB}")
print(f"      - tmdb_movies.csv (300 movies)")
print(f"   📂 Netflix   → {RAW_NF}")
print(f"      - combined_data_1.txt (~{total_nf:,} ratings)")
print()
print("🚀 ตอนนี้รัน Pipeline ได้แล้ว:")
print("   python src/pipeline.py")
print("=" * 60)
