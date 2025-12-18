import pandas as pd
import logging
import re
from pathlib import Path
from datetime import datetime

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

# Define BASE_DIR
# In Docker: /opt/airflow/scripts/transform_data.py
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
RAW_CSV = DATA_DIR / "books_data.csv"
TRANSFORMED_CSV = DATA_DIR / "books_data_transformed.csv"


def clean_text(text):
    """Clean and normalize text data."""
    if pd.isna(text) or text == "":
        return None
    
    # Convert to string and strip whitespace
    text = str(text).strip()
    
    # Remove multiple spaces
    text = re.sub(r'\s+', ' ', text)
    
    # Remove special characters at start/end
    text = text.strip('.,;:!?-_')
    
    return text if text else None


def extract_year(year_value):
    """Extract and validate year."""
    if pd.isna(year_value):
        return None
    
    try:
        year = int(year_value)
        # Validate year range (books from 1000 to current year)
        if 1000 <= year <= datetime.now().year:
            return year
        return None
    except (ValueError, TypeError):
        return None


def categorize_by_decade(year):
    """Categorize books by decade."""
    if pd.isna(year) or year is None:
        return "Unknown"
    
    try:
        year = int(year)
        if year < 1900:
            return "Pre-1900"
        elif year < 1950:
            return "1900-1949"
        elif year < 1980:
            return "1950-1979"
        elif year < 2000:
            return "1980-1999"
        elif year < 2010:
            return "2000-2009"
        elif year < 2020:
            return "2010-2019"
        else:
            return "2020+"
    except (ValueError, TypeError):
        return "Unknown"


def classify_price_range(price):
    """Classify books by price range."""
    if pd.isna(price) or price is None:
        return "Unknown"
    
    try:
        price = float(price)
        if price < 10:
            return "Budget"
        elif price < 20:
            return "Standard"
        elif price < 35:
            return "Premium"
        else:
            return "Luxury"
    except (ValueError, TypeError):
        return "Unknown"


def count_authors(author_name):
    """Count number of authors."""
    if pd.isna(author_name) or author_name is None or author_name == "":
        return 0
    
    # Split by comma and count
    authors = str(author_name).split(',')
    return len([a for a in authors if a.strip()])


def extract_primary_language(languages):
    """Extract primary language from language list."""
    if pd.isna(languages) or languages is None or languages == "":
        return "Unknown"
    
    # Get first language
    lang_list = str(languages).split(',')
    primary = lang_list[0].strip().upper() if lang_list else "Unknown"
    
    # Map common language codes
    lang_map = {
        'ENG': 'English',
        'EN': 'English',
        'FRE': 'French',
        'FR': 'French',
        'SPA': 'Spanish',
        'ES': 'Spanish',
        'GER': 'German',
        'DE': 'German',
        'ITA': 'Italian',
        'IT': 'Italian',
        'POR': 'Portuguese',
        'PT': 'Portuguese',
    }
    
    return lang_map.get(primary, primary)


def has_cover_image(cover_i):
    """Check if book has cover image."""
    if pd.isna(cover_i) or cover_i is None or cover_i == "":
        return False
    return True



def add_data_quality_score(row):
    """Calculate data quality score (0-100)."""
    score = 0
    max_score = 100
    
    # Title (20 points)
    if row['title_clean'] and len(row['title_clean']) > 3:
        score += 20
    
    # Author (20 points)
    if row['author_name_clean'] and len(row['author_name_clean']) > 2:
        score += 20
    
    # Year (20 points)
    if pd.notna(row['first_publish_year_valid']):
        score += 20
    
    # Language (15 points)
    if row['primary_language'] != 'Unknown':
        score += 15
    
    # Cover (10 points)
    if row['has_cover']:
        score += 10
    
    # Price (10 points)
    if pd.notna(row['unit_price']):
        score += 10
    
    return score


def transform_books_data():

    logging.info("Starting data transformation...")
    
    # Check if raw CSV exists
    if not RAW_CSV.exists():
        logging.error(f"Raw CSV not found: {RAW_CSV}")
        raise FileNotFoundError(f"Raw CSV not found: {RAW_CSV}")
    
    # Load raw data
    logging.info(f"Loading raw data from {RAW_CSV}")
    df = pd.read_csv(RAW_CSV)
    initial_count = len(df)
    logging.info(f"Loaded {initial_count} records")
    
    # 1. DATA CLEANING
    logging.info("Step 1: Data cleaning...")
    df['title_clean'] = df['title'].apply(clean_text)
    df['author_name_clean'] = df['author_name'].apply(clean_text)
    df['author_key_clean'] = df['author_key'].apply(clean_text)
    
    # 2. DATA VALIDATION
    logging.info("Step 2: Data validation...")
    df['first_publish_year_valid'] = df['first_publish_year'].apply(extract_year)
    
    # 3. REMOVE DUPLICATES
    logging.info("Step 3: Removing duplicates...")
    before_dedup = len(df)
    df = df.drop_duplicates(subset=['work_key'], keep='first')
    after_dedup = len(df)
    logging.info(f"Removed {before_dedup - after_dedup} duplicates")
    
    # 4. ADD DERIVED COLUMNS
    logging.info("Step 4: Adding derived columns...")
    
    # Decade categorization
    df['decade_category'] = df['first_publish_year_valid'].apply(categorize_by_decade)
    
    # Price range classification
    df['price_range'] = df['unit_price'].apply(classify_price_range)
    
    # Author count
    df['author_count'] = df['author_name_clean'].apply(count_authors)
    
    # Primary language
    df['primary_language'] = df['language'].apply(extract_primary_language)
    
    # Cover status
    df['has_cover'] = df['cover_i'].apply(has_cover_image)
    
    # Book age (years since publication)
    current_year = datetime.now().year
    df['book_age'] = df['first_publish_year_valid'].apply(
        lambda x: current_year - x if pd.notna(x) else None
    )
    
    # 5. DATA QUALITY SCORE
    logging.info("Step 5: Calculating data quality scores...")
    df['data_quality_score'] = df.apply(add_data_quality_score, axis=1)
    
    # 6. FILTER OUT LOW QUALITY RECORDS
    logging.info("Step 6: Filtering low quality records...")
    before_filter = len(df)
    # Keep only records with quality score >= 40
    df = df[df['data_quality_score'] >= 40]
    after_filter = len(df)
    logging.info(f"Filtered out {before_filter - after_filter} low quality records")
    
    # 7. REORDER AND SELECT COLUMNS
    logging.info("Step 7: Selecting final columns...")
    final_columns = [
        'work_key',
        'title_clean',
        'author_name_clean',
        'author_key_clean',
        'author_count',
        'first_publish_year_valid',
        'decade_category',
        'book_age',
        'primary_language',
        'has_cover',
        'cover_i',
        'unit_price',
        'price_range',
        'data_quality_score'
    ]
    
    df_final = df[final_columns].copy()
    
    # Rename columns for clarity
    df_final.columns = [
        'work_key',
        'title',
        'author_name',
        'author_key',
        'author_count',
        'publish_year',
        'decade_category',
        'book_age_years',
        'primary_language',
        'has_cover_image',
        'cover_id',
        'unit_price_usd',
        'price_range',
        'data_quality_score'
    ]
    
    # 8. SORT BY QUALITY SCORE
    df_final = df_final.sort_values('data_quality_score', ascending=False)
    
    # 9. SAVE TRANSFORMED DATA
    logging.info(f"Saving transformed data to {TRANSFORMED_CSV}")
    df_final.to_csv(TRANSFORMED_CSV, index=False, encoding='utf-8')
    
    final_count = len(df_final)
    logging.info(f"Transformation complete!")
    logging.info(f"Initial records: {initial_count}")
    logging.info(f"Final records: {final_count}")
    logging.info(f"Records removed: {initial_count - final_count}")
    logging.info(f"Data retention rate: {final_count/initial_count*100:.2f}%")
    
    # 10. GENERATE SUMMARY STATISTICS
    logging.info("\n=== TRANSFORMATION SUMMARY ===")
    logging.info(f"Average quality score: {df_final['data_quality_score'].mean():.2f}")
    logging.info(f"Books with cover: {df_final['has_cover_image'].sum()}")
    logging.info(f"Average price: ${df_final['unit_price_usd'].mean():.2f}")
    logging.info(f"Average book age: {df_final['book_age_years'].mean():.1f} years")
    logging.info(f"\nTop 5 decades:")
    logging.info(df_final['decade_category'].value_counts().head())
    logging.info(f"\nTop 5 languages:")
    logging.info(df_final['primary_language'].value_counts().head())
    logging.info(f"\nPrice range distribution:")
    logging.info(df_final['price_range'].value_counts())
    
    return TRANSFORMED_CSV


def run_transform():
    """Entry point for transformation."""
    try:
        output_file = transform_books_data()
        logging.info(f"Success! Transformed data saved to: {output_file}")
        return str(output_file)
    except Exception as e:
        logging.error(f"Transformation failed: {str(e)}")
        raise


if __name__ == "__main__":
    run_transform()
