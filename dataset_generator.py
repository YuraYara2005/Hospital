import pandas as pd
import random
import uuid
from datetime import datetime, timedelta

# --- CONFIGURATION ---
NUM_ROWS = 1000
OUTPUT_FILE = "hospital_dataset.csv"

DEPARTMENTS = ["ER", "ICU", "SURGERY", "GENERAL_MEDICINE", "MATERNITY", "RADIOLOGY"]
# LOWERCASE to test NiFi's ability to fix data (UPPER transformation)
EVENT_TYPES = ["admission", "transfer", "discharge"]

# Realistic notes to make the dataset look authentic
TRIAGE_NOTES = [
    "Patient complains of severe chest pain and shortness of breath.",
    "Scheduled admission for routine observation.",
    "Transfer from surgery, vitals stable but monitoring required.",
    "Patient presents with high fever and signs of dehydration.",
    "Emergency transport arrived, immediate attention required.",
    "Follow-up appointment for post-op recovery.",
    "Minor fracture in left arm, X-ray required.",
    "Maternity labor pains, contractions every 5 minutes.",
    "Routine discharge processing, patient recovery complete.",
    "Allergic reaction to medication, mild swelling observed.",
    "Severe migraine and sensitivity to light.",
    "Abdominal pain reported, possible appendicitis."
]


def generate_row():
    dept = random.choice(DEPARTMENTS)
    # Weighted choice: More admissions/discharges than transfers
    event = random.choices(EVENT_TYPES, weights=[0.45, 0.1, 0.45])[0]

    # 1. DIRTY DATA LOGIC (Patient ID)
    # 5% chance of NULL to test NiFi cleaning (COALESCE/CASE)
    if random.random() < 0.05:
        pid = ""
    else:
        pid = str(random.randint(10000, 99999))

    # 2. WAIT TIME LOGIC
    wait_time = 0
    if dept == "ER" and event == "admission":
        wait_time = random.randint(15, 150)
    elif event == "admission":
        wait_time = random.randint(0, 45)
    else:
        wait_time = 0

    # 3. NOTES LOGIC
    note = random.choice(TRIAGE_NOTES)

    # 4. BED ID LOGIC (Moved from Producer to Dataset)
    # Example: ER-105, ICU-202
    bed_id = f"{dept[:3]}-{random.randint(100, 999)}"

    # 5. DATE GENERATION (Format: DD/MM/YYYY)
    # We generate a random date within the last 30 days
    days_offset = random.randint(0, 30)
    random_date = datetime.now() - timedelta(days=days_offset)
    # Format as 02/12/2025
    date_str = random_date.strftime("%d/%m/%Y")

    return {
        "EventID": str(uuid.uuid4()),  # Generated here now
        "PID": pid,
        "Department": dept,
        "BedID": bed_id,  # Generated here now
        "EventType": event,
        "WaitTime": wait_time,
        "AdmissionDate": date_str,  # New Date Column
        "TriageNotes": note
    }


print(f"Generating {NUM_ROWS} records with EventID, BedID, and Dates...")
data = [generate_row() for _ in range(NUM_ROWS)]
df = pd.DataFrame(data)

# Save to CSV
df.to_csv(OUTPUT_FILE, index=False)
print(f"Success! Saved to {OUTPUT_FILE}")
print("\nSample of generated data (First 5 rows):")
print(df.head())