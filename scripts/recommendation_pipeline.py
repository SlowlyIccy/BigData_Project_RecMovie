from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Iterable

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "data" / "processed"


def find_first_file(candidates: Iterable[str], root: Path = PROJECT_ROOT) -> Path:
    for candidate in candidates:
        direct_path = root / candidate
        if direct_path.exists():
            return direct_path

    candidate_names = {Path(candidate).name.lower() for candidate in candidates}
    ignored_parts = {".git", ".venv", "venv", "__pycache__", "airflow_home"}
    for path in root.rglob("*.csv"):
        if ignored_parts.intersection({part.lower() for part in path.parts}):
            continue
        if path.name.lower() in candidate_names:
            return path

    raise FileNotFoundError(f"Could not find any of: {', '.join(candidates)}")


def load_inputs(ratings_path: Path | None, movies_path: Path | None) -> tuple[pd.DataFrame, pd.DataFrame]:
    ratings = pd.read_csv(
        ratings_path
        if ratings_path
        else find_first_file(("data/ratings.csv", "ratings.csv", "ml-latest-small/ratings.csv"))
    )
    movies = pd.read_csv(
        movies_path
        if movies_path
        else find_first_file(("data/movies.csv", "movies.csv", "ml-latest-small/movies.csv"))
    )
    return ratings, movies


def prepare_data(ratings: pd.DataFrame, movies: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    required_rating_cols = {"userId", "movieId", "rating"}
    required_movie_cols = {"movieId", "title"}
    missing_ratings = required_rating_cols - set(ratings.columns)
    missing_movies = required_movie_cols - set(movies.columns)
    if missing_ratings:
        raise ValueError(f"ratings data is missing columns: {sorted(missing_ratings)}")
    if missing_movies:
        raise ValueError(f"movies data is missing columns: {sorted(missing_movies)}")

    clean_ratings = ratings.dropna(subset=["userId", "movieId", "rating"]).copy()
    clean_ratings["userId"] = clean_ratings["userId"].astype(int)
    clean_ratings["movieId"] = clean_ratings["movieId"].astype(int)
    clean_ratings["rating"] = clean_ratings["rating"].astype(float)

    clean_movies = movies.dropna(subset=["movieId", "title"]).copy()
    clean_movies["movieId"] = clean_movies["movieId"].astype(int)
    return clean_ratings, clean_movies


def build_recommendations(ratings: pd.DataFrame, movies: pd.DataFrame, top_n: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    movie_stats = (
        ratings.groupby("movieId")
        .agg(avg_rating=("rating", "mean"), rating_count=("rating", "size"))
        .reset_index()
    )
    movie_stats["score"] = movie_stats["avg_rating"] * movie_stats["rating_count"].clip(lower=1).pow(0.25)

    catalog = movies.merge(movie_stats, on="movieId", how="inner")
    all_recommendations: list[pd.DataFrame] = []
    user_profiles: list[dict[str, object]] = []

    for user_id, user_ratings in ratings.groupby("userId"):
        watched_ids = set(user_ratings["movieId"])
        recommendations = (
            catalog[~catalog["movieId"].isin(watched_ids)]
            .sort_values(["score", "avg_rating", "rating_count"], ascending=False)
            .head(top_n)
            .copy()
        )
        recommendations.insert(0, "userId", int(user_id))
        recommendations["rank"] = range(1, len(recommendations) + 1)
        all_recommendations.append(recommendations)

        user_profiles.append(
            {
                "userId": int(user_id),
                "rating_count": int(len(user_ratings)),
                "avg_rating": float(user_ratings["rating"].mean()),
            }
        )

    recommendations_df = (
        pd.concat(all_recommendations, ignore_index=True)
        if all_recommendations
        else pd.DataFrame(columns=["userId", "rank", "movieId", "title", "avg_rating", "rating_count", "score"])
    )
    profiles_df = pd.DataFrame(user_profiles)
    return recommendations_df, profiles_df


def export_outputs(recommendations: pd.DataFrame, profiles: pd.DataFrame, output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    recommendations.to_csv(output_dir / "recommendations.csv", index=False)
    profiles.to_csv(output_dir / "recommendation_user_profiles.csv", index=False)
    metadata = {
        "recommendation_rows": int(len(recommendations)),
        "user_profile_rows": int(len(profiles)),
        "recommendations_file": str(output_dir / "recommendations.csv"),
        "user_profiles_file": str(output_dir / "recommendation_user_profiles.csv"),
    }
    (output_dir / "recommendation_pipeline_metadata.json").write_text(
        json.dumps(metadata, indent=2),
        encoding="utf-8",
    )


def run_pipeline(ratings_path: Path | None, movies_path: Path | None, output_dir: Path, top_n: int) -> None:
    ratings, movies = load_inputs(ratings_path, movies_path)
    clean_ratings, clean_movies = prepare_data(ratings, movies)
    recommendations, profiles = build_recommendations(clean_ratings, clean_movies, top_n)
    export_outputs(recommendations, profiles, output_dir)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build recommendation outputs for the Streamlit dashboard.")
    parser.add_argument("--ratings-path", type=Path, default=None)
    parser.add_argument("--movies-path", type=Path, default=None)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--top-n", type=int, default=10)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_pipeline(args.ratings_path, args.movies_path, args.output_dir, args.top_n)
