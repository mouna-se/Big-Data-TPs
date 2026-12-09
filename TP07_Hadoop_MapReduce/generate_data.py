import csv
from datetime import datetime, timedelta

departments = [
    "Computer Science",
    "Mathematics",
    "Physics"
]

event_types = [
    "check-in",
    "open-course",
    "library-entry"
]

with open("data/campus_events_large.csv", "w", newline="") as file:
    writer = csv.writer(file)

    writer.writerow([
        "event_id",
        "student_id",
        "event_type",
        "department",
        "event_time"
    ])

    start_time = datetime(2026, 11, 10, 7, 0, 0)

    for i in range(1, 10001):
        student_id = f"S{100 + (i % 900):03d}"
        event_type = event_types[i % 3] # نوع الحدث بالتناوب
        department = departments[(i // 3) % 3]
        event_time = start_time + timedelta(minutes=i % 180)

        writer.writerow([
            i,
            student_id,
            event_type,
            department,
            event_time.strftime("%Y-%m-%dT%H:%M:%SZ")
        ])

print("Generated 10,000 records successfully.")
