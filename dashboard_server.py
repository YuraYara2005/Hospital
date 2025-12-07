from flask import Flask, jsonify
import mysql.connector
import pandas as pd
import time

app = Flask(__name__)

# --- CONFIGURATION ---
# UPDATE THIS SECTION WITH YOUR PASSWORD
DB_CONFIG = {
    'user': 'root',
    'password': 'yara123',  # <--- PUT YOUR MYSQL PASSWORD HERE
    'host': 'localhost',
    'database': 'hospital_db',
    'port': 3306
}


def get_db_connection():
    try:
        return mysql.connector.connect(**DB_CONFIG)
    except Exception as e:
        print(f"Database Connection Error: {e}")
        return None


@app.route('/')
def index():
    try:
        with open('dashboard.html', 'r', encoding='utf-8') as f:
            return f.read()
    except FileNotFoundError:
        return "<h1>Error</h1><p>dashboard.html not found. Please ensure both files are in the same folder.</p>"


@app.route('/api/occupancy')
def get_occupancy():
    max_retries = 3
    for attempt in range(max_retries):
        try:
            conn = get_db_connection()
            if conn is None: return jsonify([])

            df = pd.read_sql("SELECT * FROM bed_occupancy", conn)
            conn.close()

            # Retry if table is momentarily empty due to Spark overwrite
            if df.empty:
                time.sleep(0.5)
                continue

            return jsonify(df.to_dict(orient='records'))
        except Exception as e:
            print(f"API Error (Occupancy): {e}")
            return jsonify([])
    return jsonify([])


@app.route('/api/wait_times')
def get_wait_times():
    try:
        conn = get_db_connection()
        if conn is None: return jsonify([])

        query = "SELECT * FROM er_wait_times ORDER BY window_end DESC LIMIT 20"
        df = pd.read_sql(query, conn)
        conn.close()

        df['window_end'] = df['window_end'].astype(str)
        return jsonify(df.to_dict(orient='records'))
    except Exception as e:
        print(f"API Error (Wait Times): {e}")
        return jsonify([])


@app.route('/api/staffing_chart')
def get_staffing_chart():
    try:
        conn = get_db_connection()
        if conn is None: return jsonify([])

        query = """
            SELECT hour_of_day, event_type, SUM(count) as total_volume 
            FROM staffing_insights 
            GROUP BY hour_of_day, event_type 
            ORDER BY hour_of_day
        """
        df = pd.read_sql(query, conn)
        conn.close()
        return jsonify(df.to_dict(orient='records'))
    except Exception as e:
        print(f"API Error (Staffing): {e}")
        return jsonify([])


if __name__ == '__main__':
    print("Starting Dashboard Server...")
    print("Ensure dashboard.html is in the same folder.")
    print("Go to http://127.0.0.1:5000 to view.")
    app.run(debug=True, port=5000)