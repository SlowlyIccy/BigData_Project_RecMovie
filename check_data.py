import pandas as pd

ratings = pd.read_parquet('data/gold/fact_ratings')
users = pd.read_parquet('data/silver/users')

print(f"Total ratings rows: {len(ratings)}")
print(f"Unique users in ratings: {ratings['userId'].nunique()}")
print(f"Total users rows: {len(users)}")
