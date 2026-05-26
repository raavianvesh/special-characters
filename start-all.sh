#!/bin/bash
# Cross-platform runner script for Oracle Special Character Validator
# Usage: ./start-all.sh [--debug] [--dry-run] [--resume] [--classification-mode={merge|overwrite}]
# Options:
#   --debug                      Enable debug logging to console
#   --dry-run                    Force dry-run mode (overrides config)
#   --resume                     Resume from previous incomplete run (skip processed tables)
#   --classification-mode=merge  How to handle classifications during dry-run: merge (default) or overwrite

set -e

echo "Oracle Special Character Validator - Setup and Run"
echo "=================================================="
echo ""

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Parse command line arguments
DEBUG_MODE=0
DRY_RUN_FLAG=""
RESUME_FLAG=""
CLASSIFICATION_MODE_FLAG=""
for arg in "$@"; do
    case "$arg" in
        --debug)
            DEBUG_MODE=1
            echo "Debug mode enabled"
            echo ""
            ;;
        --dry-run)
            DRY_RUN_FLAG="--dry-run"
            echo "Dry-run mode forced (overrides config)"
            echo ""
            ;;
        --resume)
            RESUME_FLAG="--resume"
            echo "Resume mode enabled (skipping already-processed tables)"
            echo ""
            ;;
        --classification-mode=*)
            CLASSIFICATION_MODE_FLAG="${arg#--classification-mode=}"
            if [[ "$CLASSIFICATION_MODE_FLAG" != "merge" && "$CLASSIFICATION_MODE_FLAG" != "overwrite" ]]; then
                echo "Invalid classification mode: $CLASSIFICATION_MODE_FLAG"
                echo "Valid options: merge, overwrite"
                exit 1
            fi
            echo "Classification mode: $CLASSIFICATION_MODE_FLAG (add/update or replace all)"
            echo ""
            CLASSIFICATION_MODE_FLAG="--classification-mode=$CLASSIFICATION_MODE_FLAG"
            ;;
        *)
            echo "Unknown option: $arg"
            echo "Usage: ./start-all.sh [--debug] [--dry-run] [--resume] [--classification-mode={merge|overwrite}]"
            exit 1
            ;;
    esac
done

# Function to setup portable Python
setup_portable_python() {
    local PYTHON_VERSION="3.11.8"
    local PORTABLE_DIR="$SCRIPT_DIR/python-portable"
    
    echo "Setting up portable Python..."
    echo ""
    
    # Detect OS
    local OS_TYPE=""
    local ARCH_TYPE=""
    
    if [[ "$OSTYPE" == "linux-gnu"* ]]; then
        OS_TYPE="linux"
        ARCH_TYPE=$(uname -m)
    elif [[ "$OSTYPE" == "darwin"* ]]; then
        OS_TYPE="macos"
        ARCH_TYPE=$(uname -m)
    elif [[ "$OSTYPE" == "msys" ]] || [[ "$OSTYPE" == "cygwin" ]] || [[ "$OSTYPE" == "win32" ]]; then
        OS_TYPE="windows"
        ARCH_TYPE="x86_64"
    else
        echo "WARNING: Unsupported OS type: $OSTYPE"
        return 1
    fi
    
    echo "Detected OS: $OS_TYPE ($ARCH_TYPE)"
    echo ""
    
    # Determine download URL based on OS
    local DOWNLOAD_URL=""
    local PYTHON_ARCHIVE=""
    
    case "$OS_TYPE" in
        windows)
            PYTHON_ARCHIVE="python-${PYTHON_VERSION}-embed-amd64.zip"
            DOWNLOAD_URL="https://www.python.org/ftp/python/${PYTHON_VERSION}/${PYTHON_ARCHIVE}"
            ;;
        linux)
            if [ "$ARCH_TYPE" = "x86_64" ]; then
                PYTHON_ARCHIVE="Python-${PYTHON_VERSION}.tgz"
                DOWNLOAD_URL="https://www.python.org/ftp/python/${PYTHON_VERSION}/${PYTHON_ARCHIVE}"
            else
                echo "WARNING: Unsupported Linux architecture: $ARCH_TYPE"
                return 1
            fi
            ;;
        macos)
            # Check if Homebrew is installed
            if ! command -v brew &> /dev/null; then
                echo "Homebrew not found. Installing Homebrew..."
                echo ""
                /bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)" || {
                    echo "ERROR: Failed to install Homebrew. Please install Python manually:"
                    echo "  https://www.python.org/downloads/macos/"
                    return 1
                }
                echo ""
                echo "Homebrew installed successfully!"
                
                # Add Homebrew to PATH for this session (Apple Silicon vs Intel)
                if [ -f "/opt/homebrew/bin/brew" ]; then
                    eval "$(/opt/homebrew/bin/brew shellenv)"
                elif [ -f "/usr/local/bin/brew" ]; then
                    eval "$(/usr/local/bin/brew shellenv)"
                fi
            fi
            
            echo "Installing Python via Homebrew..."
            echo ""
            brew install python || {
                echo "ERROR: Failed to install Python via Homebrew"
                return 1
            }
            echo ""
            echo "Python installed successfully via Homebrew!"
            
            # Find the Homebrew Python executable
            if command -v python3 &> /dev/null; then
                PYTHON_EXE=$(command -v python3)
                echo "Python executable: $PYTHON_EXE"
                
                # For macOS with Homebrew, we don't use portable dir
                # Instead, return success and let the main script use system Python
                return 2  # Special return code to indicate "use system Python"
            else
                echo "ERROR: Python installed but not found in PATH"
                return 1
            fi
            ;;
    esac
    
    # Download Python
    echo "Downloading Python $PYTHON_VERSION for $OS_TYPE..."
    if command -v wget &> /dev/null; then
        wget -q --show-progress "$DOWNLOAD_URL" -O "$PYTHON_ARCHIVE" || {
            echo "ERROR: Failed to download Python"
            return 1
        }
    elif command -v curl &> /dev/null; then
        curl -L --progress-bar "$DOWNLOAD_URL" -o "$PYTHON_ARCHIVE" || {
            echo "ERROR: Failed to download Python"
            return 1
        }
    else
        echo "ERROR: Neither wget nor curl found. Cannot download Python."
        return 1
    fi
    
    echo "Download complete."
    echo ""
    
    # Extract and setup based on OS
    mkdir -p "$PORTABLE_DIR"
    
    case "$OS_TYPE" in
        windows)
            echo "Extracting Python to $PORTABLE_DIR..."
            if command -v unzip &> /dev/null; then
                unzip -q "$PYTHON_ARCHIVE" -d "$PORTABLE_DIR"
            else
                echo "ERROR: unzip not found. Cannot extract Python archive."
                rm -f "$PYTHON_ARCHIVE"
                return 1
            fi
            
            # Enable pip in embedded Python
            local PTH_FILE=$(find "$PORTABLE_DIR" -name "*._pth" | head -n 1)
            if [ -f "$PTH_FILE" ]; then
                echo "Configuring Python to enable pip..."
                sed -i 's/^#import site/import site/' "$PTH_FILE"
            fi
            
            local PYTHON_EXE="$PORTABLE_DIR/python.exe"
            ;;
            
        linux)
            echo "Extracting Python source to $PORTABLE_DIR..."
            tar -xzf "$PYTHON_ARCHIVE"
            local SOURCE_DIR="Python-${PYTHON_VERSION}"
            
            echo "Building Python (this may take a few minutes)..."
            cd "$SOURCE_DIR"
            ./configure --prefix="$PORTABLE_DIR" --enable-optimizations --with-ensurepip=install > /dev/null 2>&1
            make -j$(nproc) > /dev/null 2>&1
            make install > /dev/null 2>&1
            cd "$SCRIPT_DIR"
            rm -rf "$SOURCE_DIR"
            
            local PYTHON_EXE="$PORTABLE_DIR/bin/python3"
            ;;
    esac
    
    # Clean up download
    rm -f "$PYTHON_ARCHIVE"
    
    # Verify Python executable
    if [ ! -f "$PYTHON_EXE" ]; then
        echo "ERROR: Python executable not found at $PYTHON_EXE"
        return 1
    fi
    
    echo ""
    echo "Python installed successfully!"
    echo "Python executable: $PYTHON_EXE"
    echo ""
    
    # Install pip for Windows embedded Python
    if [ "$OS_TYPE" = "windows" ]; then
        echo "Installing pip..."
        local GET_PIP_URL="https://bootstrap.pypa.io/get-pip.py"
        local GET_PIP_PATH="$PORTABLE_DIR/get-pip.py"
        
        if command -v wget &> /dev/null; then
            wget -q "$GET_PIP_URL" -O "$GET_PIP_PATH"
        elif command -v curl &> /dev/null; then
            curl -s "$GET_PIP_URL" -o "$GET_PIP_PATH"
        fi
        
        "$PYTHON_EXE" "$GET_PIP_PATH"
        rm -f "$GET_PIP_PATH"
    fi
    
    # Install required packages
    echo ""
    echo "Installing required Python packages..."
    local REQUIREMENTS_FILE="$SCRIPT_DIR/requirements.txt"
    
    if [ -f "$REQUIREMENTS_FILE" ]; then
        "$PYTHON_EXE" -m pip install --upgrade pip > /dev/null 2>&1
        "$PYTHON_EXE" -m pip install -r "$REQUIREMENTS_FILE"
        echo "Packages installed successfully."
    else
        echo "WARNING: requirements.txt not found. Packages not installed."
    fi
    
    echo ""
    echo "Portable Python setup complete!"
    echo ""
    
    return 0
}

# =============================================================================
# GITHUB COPILOT CLI SETUP
# =============================================================================
# Install GitHub Copilot CLI for AI-based column classification.
# The GitHub Copilot SDK (Python package) requires the Copilot CLI for backend communication.
# Installation methods vary by OS:
#   - Windows: winget install GitHub.Copilot
#   - macOS/Linux: brew install copilot-cli OR curl install script
# Reference: https://docs.github.com/en/copilot/how-tos/set-up/install-copilot-cli

setup_github_copilot() {
    # Check if copilot CLI is already installed first
    if command -v copilot &> /dev/null; then
        echo "GitHub Copilot CLI is already installed: $(copilot --version 2>/dev/null || echo 'version unknown')"
        echo "Skipping installation."
        echo ""
        return 0
    fi
    
    echo ""
    echo "GitHub Copilot CLI not found. Installing now..."
    echo ""
    
    # Detect OS and install accordingly
    if [[ "$OSTYPE" == "msys" ]] || [[ "$OSTYPE" == "cygwin" ]] || [[ "$OSTYPE" == "win32" ]]; then
        # Windows installation via winget
        if command -v winget &> /dev/null; then
            echo "Installing via winget..."
            winget install GitHub.Copilot --accept-source-agreements --accept-package-agreements || {
                echo "WARNING: Failed to install GitHub Copilot CLI via winget."
                echo "AI classification will fall back to pattern-based classification."
                echo ""
                echo "You can install it manually with: winget install GitHub.Copilot"
                return 1
            }
        else
            echo "WARNING: winget not found on Windows."
            echo "Please install GitHub Copilot CLI manually:"
            echo "  winget install GitHub.Copilot"
            echo ""
            echo "AI classification will fall back to pattern-based classification."
            return 1
        fi
        
    elif [[ "$OSTYPE" == "darwin"* ]]; then
        # macOS installation via Homebrew
        if command -v brew &> /dev/null; then
            echo "Installing via Homebrew..."
            brew install copilot-cli || {
                echo "WARNING: Failed to install GitHub Copilot CLI via Homebrew."
                echo "AI classification will fall back to pattern-based classification."
                echo ""
                echo "You can install it manually with: brew install copilot-cli"
                return 1
            }
        else
            # Fallback to install script
            echo "Homebrew not found. Installing via install script..."
            if command -v curl &> /dev/null; then
                curl -fsSL https://gh.io/copilot-install | bash || {
                    echo "WARNING: Failed to install GitHub Copilot CLI via install script."
                    echo "AI classification will fall back to pattern-based classification."
                    return 1
                }
            elif command -v wget &> /dev/null; then
                wget -qO- https://gh.io/copilot-install | bash || {
                    echo "WARNING: Failed to install GitHub Copilot CLI via install script."
                    echo "AI classification will fall back to pattern-based classification."
                    return 1
                }
            else
                echo "WARNING: Neither curl nor wget found. Cannot install Copilot CLI."
                echo "Please install manually: brew install copilot-cli"
                return 1
            fi
        fi
        
    elif [[ "$OSTYPE" == "linux-gnu"* ]]; then
        # Linux installation - try Homebrew first, then install script
        if command -v brew &> /dev/null; then
            echo "Installing via Homebrew..."
            brew install copilot-cli || {
                echo "Homebrew install failed, trying install script..."
                if command -v curl &> /dev/null; then
                    curl -fsSL https://gh.io/copilot-install | bash
                elif command -v wget &> /dev/null; then
                    wget -qO- https://gh.io/copilot-install | bash
                fi
            }
        else
            # Use install script
            echo "Installing via install script..."
            if command -v curl &> /dev/null; then
                curl -fsSL https://gh.io/copilot-install | bash || {
                    echo "WARNING: Failed to install GitHub Copilot CLI via install script."
                    echo "AI classification will fall back to pattern-based classification."
                    return 1
                }
            elif command -v wget &> /dev/null; then
                wget -qO- https://gh.io/copilot-install | bash || {
                    echo "WARNING: Failed to install GitHub Copilot CLI via install script."
                    echo "AI classification will fall back to pattern-based classification."
                    return 1
                }
            else
                echo "WARNING: Neither curl nor wget found. Cannot install Copilot CLI."
                echo "Please install manually from: https://docs.github.com/en/copilot/how-tos/set-up/install-copilot-cli"
                return 1
            fi
        fi
    else
        echo "WARNING: Unsupported OS type: $OSTYPE"
        echo "Please install GitHub Copilot CLI manually:"
        echo "  https://docs.github.com/en/copilot/how-tos/set-up/install-copilot-cli"
        return 1
    fi
    
    # Verify installation
    if command -v copilot &> /dev/null; then
        echo ""
        echo "GitHub Copilot CLI installed successfully!"
        echo ""
    else
        # On Windows, winget installs may require PATH refresh
        echo ""
        echo "NOTE: GitHub Copilot CLI was installed but may not be in PATH yet."
        echo "If AI classification fails, please restart your terminal and run again."
        echo ""
    fi
    
    return 0
}

# Check for system Python first (preferred over portable)
PYTHON_CMD=""

# Detect OS to check for appropriate Python command
if [[ "$OSTYPE" == "msys" ]] || [[ "$OSTYPE" == "cygwin" ]] || [[ "$OSTYPE" == "win32" ]]; then
    # Windows: check for python (not python3)
    if command -v python &> /dev/null; then
        echo "Using system Python (python)"
        PYTHON_CMD=python
    fi
elif command -v python3 &> /dev/null; then
    # macOS/Linux: check for python3 first
    echo "Using system Python (python3)"
    PYTHON_CMD=python3
elif command -v python &> /dev/null; then
    # Fallback to python if python3 not found
    echo "Using system Python (python)"
    PYTHON_CMD=python
fi

if [ -z "$PYTHON_CMD" ]; then
    # No system Python found - check if portable Python exists or set it up
    echo "No system Python found. Checking for portable Python..."
    echo ""
    
    PORTABLE_PYTHON=""
    if [ -f "$SCRIPT_DIR/python-portable/python.exe" ]; then
        PORTABLE_PYTHON="$SCRIPT_DIR/python-portable/python.exe"
    elif [ -f "$SCRIPT_DIR/python-portable/bin/python3" ]; then
        PORTABLE_PYTHON="$SCRIPT_DIR/python-portable/bin/python3"
    fi
    
    if [ -n "$PORTABLE_PYTHON" ]; then
        echo "Using portable Python: $PORTABLE_PYTHON"
        PYTHON_CMD="$PORTABLE_PYTHON"
    else
        # Portable Python not found - set it up
        echo "Portable Python not found. Setting up now..."
        echo ""
        setup_portable_python
        SETUP_RESULT=$?
        
        if [ $SETUP_RESULT -eq 0 ]; then
            # Re-check for portable Python after setup
            if [ -f "$SCRIPT_DIR/python-portable/python.exe" ]; then
                PORTABLE_PYTHON="$SCRIPT_DIR/python-portable/python.exe"
            elif [ -f "$SCRIPT_DIR/python-portable/bin/python3" ]; then
                PORTABLE_PYTHON="$SCRIPT_DIR/python-portable/bin/python3"
            fi
            
            if [ -n "$PORTABLE_PYTHON" ]; then
                echo "Using portable Python: $PORTABLE_PYTHON"
                PYTHON_CMD="$PORTABLE_PYTHON"
            else
                echo "ERROR: Portable Python setup completed but executable not found."
                exit 1
            fi
        elif [ $SETUP_RESULT -eq 2 ]; then
            # macOS Homebrew installation completed - use system Python
            echo ""
            if command -v python3 &> /dev/null; then
                echo "Using newly installed Python (python3)"
                PYTHON_CMD=python3
            elif command -v python &> /dev/null; then
                echo "Using newly installed Python (python)"
                PYTHON_CMD=python
            else
                echo "ERROR: Python was installed but not found in PATH."
                echo "Please restart your terminal and run this script again."
                exit 1
            fi
        else
            echo "ERROR: Portable Python setup failed."
            echo "Please install Python 3.9+ from https://www.python.org"
            exit 1
        fi
    fi
fi

echo "Using Python: $PYTHON_CMD"
echo ""

# Check if virtual environment exists
if [ ! -d "venv" ]; then
    # Skip venv creation if using portable Python (it doesn't need venv)
    if [ "$PYTHON_CMD" != "$PORTABLE_PYTHON" ] && ! echo "$PYTHON_CMD" | grep -q "python-portable"; then
        echo "Creating virtual environment..."
        "$PYTHON_CMD" -m venv venv || { echo "Failed to create virtual environment"; exit 1; }
        echo "Virtual environment created."
        echo ""
    fi
fi

# Activate virtual environment (skip if using portable Python)
if [ "$PYTHON_CMD" != "$PORTABLE_PYTHON" ] && ! echo "$PYTHON_CMD" | grep -q "python-portable"; then
    echo "Activating virtual environment..."
    if [ -f "venv/Scripts/activate" ]; then
        # Windows
        source venv/Scripts/activate
    elif [ -f "venv/bin/activate" ]; then
        # macOS/Linux
        source venv/bin/activate
    else
        echo "ERROR: Could not find virtual environment activation script."
        exit 1
    fi
fi

# Install/update dependencies (skip if using portable Python with packages already installed)
if [ "$PYTHON_CMD" != "$PORTABLE_PYTHON" ] && ! echo "$PYTHON_CMD" | grep -q "python-portable"; then
    # Setup GitHub Copilot CLI before installing Python packages
    # This ensures the CLI is available when the copilot SDK runs
    # (skips if already installed)
    setup_github_copilot
    
    # Check if packages are already installed (using detected PYTHON_CMD)
    if "$PYTHON_CMD" -c "import oracledb, yaml, pytz, pydantic" 2>/dev/null; then
        echo "Dependencies already installed. Skipping..."
    else
        echo "Installing dependencies..."
        "$PYTHON_CMD" -m pip install -q --upgrade pip || { echo "Failed to upgrade pip"; exit 1; }
        "$PYTHON_CMD" -m pip install -q -r requirements.txt || {
            echo "Warning: Could not install from requirements.txt"
            echo "Checking if packages are already installed..."
            if ! "$PYTHON_CMD" -c "import oracledb, yaml, pytz, pydantic" 2>/dev/null; then
                echo "ERROR: Required packages not found. Please install manually:"
                echo "  pip install oracledb PyYAML pytz pydantic"
                exit 1
            fi
            echo "Required packages are already installed. Continuing..."
        }
    fi
else
    if [ "$PYTHON_CMD" = "$PORTABLE_PYTHON" ] || echo "$PYTHON_CMD" | grep -q "python-portable"; then
        echo "Using portable Python (dependencies pre-installed, Copilot CLI check skipped)"
    else
        echo "Using system Python. Checking for GitHub Copilot CLI..."
        setup_github_copilot || true  # Don't fail if Copilot setup fails - AI classification will fall back
    fi
fi

# Check if config file exists
if [ ! -f "db_config.yaml" ]; then
    echo ""
    echo "WARNING: db_config.yaml not found!"
    echo "Please create db_config.yaml with your database connection details."
    echo "See the README 'Configuration' section for an example." 
    exit 1
fi

# Run the script
echo ""
echo "Starting scheduler daemon in background..."
LOG_FILE="validation_results/scheduler.log"
mkdir -p validation_results
"$PYTHON_CMD" src/validator/scheduler_daemon.py db_config.yaml validation_results >> "$LOG_FILE" 2>&1 &
SCHEDULER_PID=$!
echo "Scheduler daemon started (PID: $SCHEDULER_PID)"
sleep 2

echo ""
echo "Starting dashboard server in background..."
echo "Dashboard URL: http://localhost:5000"
"$PYTHON_CMD" src/dashboard/app.py &
DASHBOARD_PID=$!
sleep 2

echo ""
echo "Starting validation..."
echo "=================================================="
if [ "$DEBUG_MODE" -eq 1 ]; then
    VALIDATOR_DEBUG=1 "$PYTHON_CMD" src/validator/special_characters.py $VALIDATE_CONFIG_FLAG $DRY_RUN_FLAG $RESUME_FLAG $CLASSIFICATION_MODE_FLAG
else
    "$PYTHON_CMD" src/validator/special_characters.py $VALIDATE_CONFIG_FLAG $DRY_RUN_FLAG $RESUME_FLAG $CLASSIFICATION_MODE_FLAG
fi

echo ""
echo "Dashboard is running at http://localhost:5000"
echo "Scheduler daemon is running (PID: $SCHEDULER_PID)"
echo "Press Ctrl+C to stop all services"
echo ""

# Cleanup function to stop dashboard on exit (scheduler continues running)
cleanup() {
    echo ""
    echo "Shutting down services..."
    echo "Note: Scheduler daemon (PID: $SCHEDULER_PID) will continue running to execute scheduled jobs"
    if [ ! -z "$DASHBOARD_PID" ] && kill -0 "$DASHBOARD_PID" 2>/dev/null; then
        echo "Stopping dashboard (PID: $DASHBOARD_PID)..."
        kill "$DASHBOARD_PID" 2>/dev/null || true
        sleep 1
        kill -9 "$DASHBOARD_PID" 2>/dev/null || true
    fi
    echo "Dashboard stopped. Scheduler daemon continues in background."
}

# Register cleanup to run on exit
trap cleanup EXIT

# Wait for dashboard process (will continue to accept Ctrl+C)
wait "$DASHBOARD_PID"
