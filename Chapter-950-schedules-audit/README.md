# Chapter 950 - Bylaw Schedule Audit

## Overview
This analysis examines the textual structure and typology pattern of curb regulatory schedules under Chapter 950 of the Toronto Municipal Code.

The schedules contain geographic descriptions that vary in wording, format, and level of detail. The analysis uses Python to consolidate the schedules, classify geographic descriptions, and identify potential data-quality checks. A separate HTML dashboard visualizes the results run locally.

The analysis covers 19 schedules and 34,667 records that have been downloaded as CSV files from the Chapter 950 website.

## Files and Requirements
| File | Purpose |
|---|---|
| `chapter-950-curb-schedules-audit.py` | Consolidates and analyzes the original Produces a master dataset and supporting reports.|schedule CSVs. 
| `analysis-dashboard.html` | Loads the generated CSV outputs and displays the results through an interactive dashboard.
| `master_records.csv` | Contains the combined records and classifications |

Software requirements

    Python 3.9 or later.

## Libraries and Methods
Python libraries and methods:
| Library / Method | Purpose |
|---|---|
| `re (built-in Python library)`| Detect recurring textual and geographic patterns using regular expressions
| `re.search()` | Identify keywords or spatial references within descriptions
| `re.match()` | Detect patterns at the beginning of descriptions
| `re.fullmatch()` | Check whether an entire description matches a pattern
| `re.finditer()` | Extract multiple measured references from a description

**Examples of predefined rules:**
| Pattern	Detection | method |
|---|---|
| Measured distance | Numeric value followed by metres, meters, or m
| Point-based reference	| Keyword point, optionally combined with a measured distance
| Roadway-side reference | Direction such as North, South, East, or West, followed by side
| Named-place pair | Two location references joined by and, without a detected measurement
| Approximate location | Keywords such as approximately, approx., or about

- The `classify_spatial()` function assigns one primary category using ordered conditions. 
- `spatial_wording_form()` identifies more specific wording structures.
- `spatial_features()` detects additional textual characteristics that may overlap.

**Optional packages and references** 

For additional text and street-name validation,
you may download en_CA.dic and en_CA.aff from the [LibreOffice dictionaries repository](https://github.com/LibreOffice/dictionaries/tree/master/en)

    spylls: Required when using a Canadian English dictionary. Both en_CA.dic and en_CA.aff must be available in the same folder.

    pyspellchecker: Optional additional spelling checks.

    Toronto Centreline (TCL): Optional CSV or GeoJSON reference for checking street names.

    municipal_terms.csv: Optional list of reviewed municipal terminology.

Install optional Python packages using:

` python -m pip install spylls pyspellchecker ` 

## Running the Python Analysis

Step 1 - Prepare the input files

Download the original Chapter 950 schedule CSVs from (https://was-intra-qa.toronto.ca/webapps/MuniCode/) and save them in one folder, for example:

`C:\Chapter950\original_schedules` 

The script expects the original City CSV structure, with four introductory records followed by column headers in the fifth record.

Step 2 - Run the script in a compilor editor.

Open the folder containing chapter-950-curb-schedules-audit.py, with the script folder and CSV files.

For additional street-name and dictionary checks, use, for example:

`python .chapter-950-curb-schedules-audit.py "C:\Chapter950\original_schedules" --tcl "C:\path\to\centreline.csv" --canadian-dic "C:\path\to\en_CA.dic" --municipal-terms "C:\path\to\municipal_terms.csv"`

## Review the outputs

The script automatically creates a timestamped folder under audit_results, beside the input folder.

Key outputs include:
| Output | Description |
|---|---|
| `master_records.csv` | Combined records, original fields, and location classifications
| `spatial_patterns.csv` | Spatial categories, wording forms, frequencies, and examples
| `description_summary.csv` | Original wording and category summaries
| `duplicate_groups.csv` | Exact duplicate records within source schedules
| `flagged_records.csv` | For data-quality checks
| `cross_schedule_matches.csv` | Candidate location matches across schedules
| `street_name_validation.csv` | Street-name reference checks, when TCL is provided
| `audit_inventory.json` | Source-file details, processing information, and summary statistics

## Using the HTML Dashboard

The dashboard runs locally.

Step 1: Download or open analysis-dashboard.html in a browser.

Step 2: On the dashboard, click Choose Files.

Step 3: Select master_records.csv from the Python output folder. You can also select audit_inventory.json, flagged_records.csv, street_name_validation.csv, and text_typo_candidates.csv for additional details.

Step 4: Click Load selected files.

Step 5: Navigate the dashboard sections:
| Section | What it shows |
|---|---|
| Spatial Pattern Gallery | Categories, wording forms, frequencies, and original examples
| Feature Comparison | Common textual features, including distance, direction, and reference points
| Original Records | Searchable records with source-file references
| Exact Duplicates | Identical records within individual schedules
| Data Quality & Coverage | Potential issues and schedule-level summaries
| Text and Street Validation | Potential spelling issues and street-name reference checks

## Important Notes

    Spatial classifications are based on predefined textual rules and regular expressions.

    Exact duplicates are identified by comparing all original fields within the same schedule.

    Cross-schedule matches are potential textual matches, and they are not geographically confirmed.

    Street-name checks merely identify candidates for review.

    Amendment annotations reflect a regulation status and whether it remains in effect.

