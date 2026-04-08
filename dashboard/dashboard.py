import gradio as gr
import pandas as pd
import psycopg2
from sqlalchemy import create_engine
import time

# Database connection string (using localhost since Dashboard runs on your Windows machine)
DB_URL = "postgresql://postgres:postgres@localhost:5432/postgres"

def get_db_data():
    try:
        # Create engine and pull data
        engine = create_engine(DB_URL)
        query = "SELECT equipment_id, state, activity, utilization_percent, timestamp_str, recorded_at FROM equipment_logs ORDER BY id DESC"
        df = pd.read_sql(query, engine)
        
        # Calculate some quick stats for the dashboard
        total_active = len(df[df['state'] == 'ACTIVE'])
        total_idle = len(df[df['state'] == 'INACTIVE'])
        avg_util = df['utilization_percent'].mean() if not df.empty else 0
        
        summary_text = f"### 🚀 Live Stats\n**Total Records:** {len(df)} | **Active Events:** {total_active} | **Avg. Utilization:** {avg_util:.2f}%"
        
        return df, summary_text
    except Exception as e:
        return pd.DataFrame({"Error": [f"Could not connect to DB: {e}"]}), "### ❌ Connection Error"

# Build the Gradio Interface
with gr.Blocks(title="Construction AI Monitor") as demo:
    gr.Markdown("# 🏗️ Construction Equipment Activity Dashboard")
    gr.Markdown("Real-time analytics pulled from the PostgreSQL database.")
    
    stats_output = gr.Markdown("Loading stats...")
    db_table = gr.Dataframe(interactive=False)
    
    # Auto-refresh every 5 seconds
    demo.load(get_db_data, inputs=None, outputs=[db_table, stats_output])
    # Create a timer that triggers the refresh every 5 seconds
    timer = gr.Timer(5)
    timer.tick(get_db_data, inputs=None, outputs=[db_table, stats_output])

if __name__ == "__main__":
    print("--- Starting Dashboard ---")
    demo.launch(server_name="127.0.0.1", server_port=7860)