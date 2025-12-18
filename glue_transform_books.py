import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType, StringType
from datetime import datetime
import re

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Data quality ruleset
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0,
        IsComplete "title",
        IsComplete "work_key"
    ]
"""

# ========== TRANSFORMATION FUNCTIONS ==========

def clean_text(text):
    """Clean and normalize text data."""
    if text is None or text == "":
        return None
    text = str(text).strip()
    # Remove newlines and carriage returns
    text = text.replace('\n', ' ').replace('\r', ' ')
    # Replace double quotes with single quotes
    text = text.replace('"', "'")
    # Normalize whitespace
    text = re.sub(r'\s+', ' ', text)
    text = text.strip('.,;:!?-_')
    return text if text else None

def extract_year(year_value):
    """Extract and validate year."""
    if year_value is None:
        return None
    try:
        year = int(year_value)
        if 1000 <= year <= datetime.now().year:
            return year
        return None
    except (ValueError, TypeError):
        return None

def categorize_by_decade(year):
    """Categorize books by decade."""
    if year is None:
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
    if price is None:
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

def extract_primary_language(language_str):
    """Extract primary language from language string."""
    if language_str is None or language_str == "":
        return "Unknown"
    languages = str(language_str).split(',')
    return languages[0].strip() if languages else "Unknown"

def count_authors(author_name):
    """Count number of authors."""
    if author_name is None or author_name == "":
        return 0
    return len(str(author_name).split(','))

def calculate_quality_score(title, author, year, language, has_cover, price):
    """Calculate data quality score (0-100)."""
    score = 0
    
    # Title (20 points)
    if title and len(str(title)) > 3:
        score += 20
    
    # Author (20 points)
    if author and len(str(author)) > 2:
        score += 20
    
    # Year (20 points)
    if year is not None:
        score += 20
    
    # Language (15 points)
    if language and language != 'Unknown':
        score += 15
    
    # Cover (15 points)
    if has_cover:
        score += 15
    
    # Price (10 points)
    if price is not None:
        score += 10
    
    return score

# Register UDFs
clean_text_udf = F.udf(clean_text, StringType())
extract_year_udf = F.udf(extract_year, IntegerType())
categorize_decade_udf = F.udf(categorize_by_decade, StringType())
classify_price_udf = F.udf(classify_price_range, StringType())
extract_language_udf = F.udf(extract_primary_language, StringType())
count_authors_udf = F.udf(count_authors, IntegerType())
calculate_quality_udf = F.udf(calculate_quality_score, IntegerType())

# ========== READ DATA FROM S3 ==========
print("Reading data from S3...")
# Read ALL CSV files in the raw/books/ folder
AmazonS3_node = glueContext.create_dynamic_frame.from_options(
    format_options={
        "quoteChar": "\"", 
        "withHeader": True, 
        "separator": ",",
        "optimizePerformance": False
    }, 
    connection_type="s3", 
    format="csv", 
    connection_options={
        "paths": ["s3://de-books-project/raw/books/"],
        "recurse": True,
        "useS3ListImplementation": True
    }, 
    transformation_ctx="AmazonS3_node"
)

# Convert to Spark DataFrame for easier transformations
df = AmazonS3_node.toDF()
print(f"Initial records: {df.count()}")

# ========== DATA CLEANING ==========
print("Step 1: Data cleaning...")
df = df.withColumn("title_clean", clean_text_udf(F.col("title")))
df = df.withColumn("author_name_clean", clean_text_udf(F.col("author_name")))
df = df.withColumn("author_key_clean", clean_text_udf(F.col("author_key")))

# ========== DATA VALIDATION ==========
print("Step 2: Data validation...")
df = df.withColumn("first_publish_year_valid", extract_year_udf(F.col("first_publish_year")))

# ========== REMOVE DUPLICATES ==========
print("Step 3: Removing duplicates...")
initial_count = df.count()
df = df.dropDuplicates(["work_key"])
duplicates_removed = initial_count - df.count()
print(f"Duplicates removed: {duplicates_removed}")

# ========== FEATURE ENGINEERING ==========
print("Step 4: Feature engineering...")

# Primary language
df = df.withColumn("primary_language", extract_language_udf(F.col("language")))

# Has cover image
df = df.withColumn("has_cover", 
    F.when((F.col("cover_i").isNotNull()) & (F.col("cover_i") != ""), True)
    .otherwise(False))

# Author count (use original author_name to preserve comma structure)
df = df.withColumn("author_count", count_authors_udf(F.col("author_name")))

# Decade category
df = df.withColumn("decade_category", categorize_decade_udf(F.col("first_publish_year_valid")))

# Book age in years
current_year = datetime.now().year
df = df.withColumn("book_age", 
    F.when(F.col("first_publish_year_valid").isNotNull(), 
           F.lit(current_year) - F.col("first_publish_year_valid"))
    .otherwise(None))

# Price range
df = df.withColumn("unit_price_float", F.col("unit_price").cast(DoubleType()))
df = df.withColumn("price_range", classify_price_udf(F.col("unit_price_float")))

# ========== DATA QUALITY SCORE ==========
print("Step 5: Calculating data quality score...")
df = df.withColumn("data_quality_score", 
    calculate_quality_udf(
        F.col("title_clean"),
        F.col("author_name_clean"),
        F.col("first_publish_year_valid"),
        F.col("primary_language"),
        F.col("has_cover"),
        F.col("unit_price_float")
    ))

# ========== DATA FILTERING ==========
print("Step 6: Filtering data...")
# Keep only records with minimum quality
df = df.filter(F.col("data_quality_score") >= 40)
print(f"Records after quality filtering: {df.count()}")

# ========== SELECT FINAL COLUMNS ==========
print("Step 7: Selecting final columns...")
df_final = df.select(
    F.col("work_key"),
    # Remove any remaining newlines and quotes from title
    F.regexp_replace(F.regexp_replace(F.col("title_clean"), "[\\n\\r]", " "), '"', "'").alias("title"),
    # Replace commas with semicolons in author fields
    F.regexp_replace(F.col("author_name_clean"), ",", ";").alias("author_name"),
    F.regexp_replace(F.col("author_key_clean"), ",", ";").alias("author_key"),
    F.col("author_count"),
    F.col("first_publish_year_valid").alias("publish_year"),
    F.col("decade_category"),
    F.col("book_age").alias("book_age_years"),
    F.col("primary_language"),
    F.col("has_cover").alias("has_cover_image"),
    F.col("cover_i").alias("cover_id"),
    F.col("unit_price_float").alias("unit_price_usd"),
    F.col("price_range"),
    F.col("data_quality_score")
)

# Sort by quality score and title
df_final = df_final.orderBy(F.desc("data_quality_score"), "title")

print(f"Final records: {df_final.count()}")

# ========== DATA QUALITY EVALUATION ==========
print("Step 8: Running data quality checks...")
final_dynamic_frame = DynamicFrame.fromDF(df_final, glueContext, "final_dynamic_frame")

EvaluateDataQuality().process_rows(
    frame=final_dynamic_frame, 
    ruleset=DEFAULT_DATA_QUALITY_RULESET, 
    publishing_options={
        "dataQualityEvaluationContext": "EvaluateDataQuality_node", 
        "enableDataQualityResultsPublishing": True
    }, 
    additional_options={
        "dataQualityResultsPublishing.strategy": "BEST_EFFORT", 
        "observations.scope": "ALL"
    }
)

# ========== WRITE TO S3 ==========
print("Step 9: Writing transformed data to S3...")
glueContext.write_dynamic_frame.from_options(
    frame=final_dynamic_frame, 
    connection_type="s3", 
    format="csv", 
    connection_options={
        "path": "s3://de-books-project/transform/", 
        "partitionKeys": []
    }, 
    format_options={
        "writeHeader": True,
        "quoteChar": "\""
    },
    transformation_ctx="AmazonS3_output"
)

print("Transformation completed successfully!")
print(f"Transformed data saved to: s3://de-books-project/transformed/")

job.commit()
