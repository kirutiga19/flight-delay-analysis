import pandas as pd
import plotly.express as px
from prettytable import PrettyTable
from datetime import datetime

print("[INFO] Loading flight delay data...")

# Load the CSV file
df = pd.read_csv("data/flights_data.csv")

# Ensure required columns exist
required_columns = ['FlightID', 'Airline', 'ScheduledDeparture', 'ActualDeparture',
                    'ScheduledArrival', 'ActualArrival', 'DelayReason']
for col in required_columns:
    if col not in df.columns:
        raise ValueError(f"Missing column in CSV: {col}")

print("[INFO] Data loaded successfully!")

# Convert time strings to datetime objects
def convert_to_datetime(time_str):
    return datetime.strptime(time_str, "%H:%M")

print("[INFO] Calculating delay durations...")
df['ScheduledDeparture'] = df['ScheduledDeparture'].apply(convert_to_datetime)
df['ActualDeparture'] = df['ActualDeparture'].apply(convert_to_datetime)
df['ScheduledArrival'] = df['ScheduledArrival'].apply(convert_to_datetime)
df['ActualArrival'] = df['ActualArrival'].apply(convert_to_datetime)

# Calculate delays in minutes
df['DepartureDelay'] = (df['ActualDeparture'] - df['ScheduledDeparture']).dt.total_seconds() / 60
df['ArrivalDelay'] = (df['ActualArrival'] - df['ScheduledArrival']).dt.total_seconds() / 60

# Handle negative or zero delays (no delay)
df['DepartureDelay'] = df['DepartureDelay'].apply(lambda x: max(x, 0))
df['ArrivalDelay'] = df['ArrivalDelay'].apply(lambda x: max(x, 0))

# Calculate total delay
df['TotalDelay'] = df['DepartureDelay'] + df['ArrivalDelay']

print("[INFO] Starting Flight Delay Analysis (Reason as Parent)")

# Aggregate delay by Airline and Delay Reason
agg_df = df.groupby(['Airline', 'DelayReason']).agg({
    'DepartureDelay': 'sum',
    'ArrivalDelay': 'sum',
    'TotalDelay': 'sum'
}).reset_index()

# Display data in a nice table
table = PrettyTable()
table.field_names = ["Airline", "DelayReason", "TotalDepartureDelay", "TotalArrivalDelay", "TotalDelay"]

for _, row in agg_df.iterrows():
    table.add_row([
        row['Airline'], row['DelayReason'],
        round(row['DepartureDelay'], 1),
        round(row['ArrivalDelay'], 1),
        round(row['TotalDelay'], 1)
    ])

print(table)
print("[INFO] --- Data Formatted for Sunburst Visualization ---")

# Prepare data for Plotly Sunburst
sunburst_df = agg_df.copy()
sunburst_df['Parent'] = sunburst_df['DelayReason'].replace({
    'Weather': 'Weather',
    'Technical issue': 'Technical Issue',
    'Technical Issue': 'Technical Issue',
    'Air Traffic Control (ATC)': 'Air Traffic Control (ATC)',
    'Late Arrival of Aircraft': 'Late Arrival of Aircraft',
    'Operational Reasons': 'Operational Reasons'
})

# Create Sunburst Chart
fig = px.sunburst(
    sunburst_df,
    path=['Parent', 'Airline'],
    values='TotalDelay',
    color='Parent',
    title="Flight Delay Analysis in India (Total Delay in Minutes)",
    color_discrete_sequence=px.colors.sequential.Purples
)

# Save dashboard as HTML
output_file = "flight_delay_dashboard_optimized.html"
fig.write_html(output_file)

print(f"[SUCCESS] Dashboard created: {output_file}")
print("[INFO] Open it in your browser to view the visualization.")
