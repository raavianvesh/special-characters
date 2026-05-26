"""Flask dashboard application for validation results."""

import sys
import json
from pathlib import Path

# Add src directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from flask import Flask, jsonify, render_template, Response

from dashboard.data_loader import ValidationDataLoader
from validator.config import ConfigLoader

app = Flask(__name__)

# Configure Flask to escape control characters in JSON responses
app.config['JSON_SORT_KEYS'] = False

# Determine project root and output directory
PROJECT_ROOT = Path(__file__).parent.parent.parent
CONFIG_FILE = PROJECT_ROOT / "db_config.yaml"
OUTPUT_DIR = PROJECT_ROOT / "validation_results"

data_loader = None

# Load dashboard configuration from config file (fail fast if invalid)
config = ConfigLoader(CONFIG_FILE).load()
dashboard_config = config.get("dashboard", {})

dashboard_host = dashboard_config.get("host", "0.0.0.0")
dashboard_port = dashboard_config.get("port", 5000)
polling_interval = dashboard_config.get("csv_polling_interval", 30)
# Clamp to valid range (min 5 seconds, max 300 seconds)
polling_interval = max(5, min(300, polling_interval))

# Initialize data loader with polling interval from config
data_loader = ValidationDataLoader(OUTPUT_DIR, polling_interval=polling_interval)


@app.route("/")
def index():
    """Render the main dashboard page."""
    return render_template("index.html")


@app.route("/api/schemas")
def get_schemas():
    """Get list of available schemas."""
    schemas = data_loader.get_schemas()
    return jsonify({"schemas": schemas})


@app.route("/api/databases")
def get_databases():
    """Get list of available databases/aliases.
    
    Returns:
        JSON object with 'databases' list of database aliases
    """
    databases = data_loader.get_databases()
    return jsonify({"databases": databases})


@app.route("/api/database/<database_alias>/schemas")
def get_database_schemas(database_alias: str):
    """Get schemas for a specific database.
    
    Args:
        database_alias: Database alias (e.g., 'default_database' or 'PROD')
    
    Returns:
        JSON object with 'schemas' list of schema names in the database
    """
    schemas = data_loader.get_schemas_for_database(database_alias)
    return jsonify({"schemas": schemas})


@app.route("/api/last-modified")
def get_last_modified():
    """Get last modification timestamp for polling."""
    return jsonify({"last_modified": data_loader.get_last_modified()})


@app.route("/api/schema/<schema>/stats")
def get_schema_stats(schema: str):
    """Get statistics for a schema."""
    stats = data_loader.get_schema_stats(schema)
    return jsonify(stats)


@app.route("/api/schema/<schema>/characters")
def get_schema_characters(schema: str):
    """Get character distribution for a schema."""
    distribution = data_loader.get_schema_character_distribution(schema)
    # Use json.dumps with ensure_ascii=True to properly escape control characters
    json_response = json.dumps({"characters": distribution}, ensure_ascii=True)
    return Response(json_response, mimetype='application/json')


@app.route("/api/schema/<schema>/tables")
def get_schema_tables(schema: str):
    """Get list of tables for a schema."""
    tables = data_loader.get_tables_for_schema(schema)
    return jsonify({"tables": tables})


@app.route("/api/schema/<schema>/table/<table>/characters")
def get_table_characters(schema: str, table: str):
    """Get character distribution for a specific table."""
    distribution = data_loader.get_table_character_distribution(schema, table)
    # Use json.dumps with ensure_ascii=True to properly escape control characters
    json_response = json.dumps({"characters": distribution}, ensure_ascii=True)
    return Response(json_response, mimetype='application/json')


@app.route("/test")
def test_page():
    """Test page to debug API."""
    return """
    <!DOCTYPE html>
    <html>
    <head>
        <title>API Test</title>
        <style>
            body { font-family: monospace; background: #f5f5f5; padding: 20px; }
            #output { background: white; border: 1px solid #ddd; padding: 10px; max-height: 600px; overflow-y: auto; }
            p { margin: 2px 0; padding: 2px; }
            button { padding: 10px 20px; font-size: 14px; }
            select { margin-top: 20px; padding: 5px; }
            .error { color: red; }
            .success { color: green; }
        </style>
    </head>
    <body>
        <h1>Flask API Test</h1>
        <button onclick="testAPI()">Test API Now</button>
        <div id="output"></div>
        
        <script>
            async function testAPI() {
                const output = document.getElementById('output');
                output.innerHTML = '';
                
                const logLine = (text, isError = false) => {
                    console.log(text);
                    const p = document.createElement('p');
                    p.textContent = text;
                    p.className = isError ? 'error' : '';
                    output.appendChild(p);
                };
                
                try {
                    logLine('Starting API test...');
                    
                    const response = await fetch('/api/schemas');
                    logLine('✓ Got schemas response: ' + response.status);
                    const data = await response.json();
                    logLine('✓ Schemas: ' + JSON.stringify(data));
                    
                    if (data.schemas && data.schemas.length > 0) {
                        const schema = data.schemas[0];
                        logLine('Testing schema: ' + schema);
                        
                        const charResponse = await fetch(`/api/schema/${schema}/characters`);
                        logLine('✓ Got characters response: ' + charResponse.status);
                        const charData = await charResponse.json();
                        
                        logLine('Response keys: ' + Object.keys(charData).join(', '));
                        logLine('Has "characters" property: ' + ('characters' in charData));
                        logLine('Characters is array: ' + Array.isArray(charData.characters));
                        logLine('Characters count: ' + (charData.characters ? charData.characters.length : 'null'));
                        
                        if (charData.characters && charData.characters.length > 0) {
                            logLine('First character object: ' + JSON.stringify(charData.characters[0]));
                            
                            // Try to populate a select element
                            const select = document.createElement('select');
                            select.id = 'test-select';
                            charData.characters.slice(0, 10).forEach((char, index) => {
                                const option = document.createElement('option');
                                option.value = index;
                                option.textContent = `${char.codepoint} - Count: ${char.count}`;
                                select.appendChild(option);
                            });
                            logLine('✓ Successfully created select element with ' + select.options.length + ' options');
                            output.appendChild(select);
                            logLine('✓ Select element appended to DOM');
                            logLine('Select options.length property: ' + document.getElementById('test-select').options.length);
                        }
                    }
                } catch (error) {
                    logLine('ERROR: ' + error.message, true);
                    logLine('Stack: ' + error.stack, true);
                }
            }
            
            // Auto-run on load
            window.addEventListener('load', () => {
                logLine = (text) => {
                    console.log('Auto test: ' + text);
                };
                testAPI();
            });
        </script>
    </body>
    </html>
    """


@app.route("/api/schema/<schema>/table/<table>/primary-keys")
def get_table_primary_keys(schema: str, table: str):
    """Get primary keys for a specific table."""
    keys_data = data_loader.get_table_primary_keys(schema, table)
    return jsonify(keys_data)


@app.route("/api/schema/<schema>/table/<table>/metrics")
def get_table_metrics(schema: str, table: str):
    """Get column-level performance metrics for a specific table."""
    result = data_loader.get_column_metrics(schema, table)
    return jsonify(result)


def main():
    """Run the dashboard server."""
    print("Starting dashboard server...")
    print(f"Output directory: {OUTPUT_DIR}")
    print(f"Dashboard URL: http://{dashboard_host}:{dashboard_port}")
    app.run(host=dashboard_host, port=dashboard_port, debug=False)


if __name__ == "__main__":
    main()
