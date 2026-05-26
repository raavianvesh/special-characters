"""
AI-Powered Column Classification Module.

Uses GitHub Copilot SDK to classify database column names into predefined types
based on semantic understanding of column names.

This module provides intelligent column classification that goes beyond simple
pattern matching, using AI to understand the semantic meaning of column names
and map them to appropriate validation types.

Example:
    classifier = AIColumnClassifier(valid_types=["person_name", "email", "address"])
    
    # Classify columns using AI
    results = await classifier.classify_columns(
        schema="HR",
        table="EMPLOYEES", 
        columns=["FIRST_NAME", "EMAIL_ADDRESS", "STREET_LINE1"]
    )
    # Returns: {"FIRST_NAME": "person_name", "EMAIL_ADDRESS": "email", "STREET_LINE1": "address"}
"""

import asyncio
import json
import logging
import threading
from typing import Dict, List, Optional, Set

from .utils.sanitization import sanitize_for_log


class AIColumnClassifier:
    """Classifies database columns using AI-powered semantic understanding.
    
    Uses the GitHub Copilot SDK to analyze column names and suggest
    appropriate classification types based on their semantic meaning.
    
    Thread Safety:
        This class creates a new Copilot session per classification batch.
        Multiple instances can safely run concurrently.
    
    Attributes:
        valid_types: Set of valid classification type names.
        default_type: Fallback type when AI classification fails.
        logger: Logger instance for this class.
    """
    
    def __init__(
        self,
        valid_types: Set[str],
        default_type: str = "superset",
        enabled: bool = True,
        type_descriptions: Optional[Dict[str, str]] = None,
    ) -> None:
        """Initialize AI classifier.
        
        Args:
            valid_types: Set of valid type names that AI can classify into.
            default_type: Fallback type when classification fails.
            enabled: Whether AI classification is enabled.
            type_descriptions: Optional dict mapping type names to descriptions
                that help the AI understand what each type is for.
        """
        self.valid_types = valid_types
        self.default_type = default_type
        self.enabled = enabled
        self.type_descriptions = type_descriptions or {}
        self.logger = logging.getLogger(__name__)
        self._client = None
        self._client_init_attempted = False  # Track if we've already tried to initialize
        self._client_available = False  # Track if Copilot SDK is available
        
        if not valid_types:
            self.logger.warning("No valid types provided for AI classification")
            self.enabled = False
        
        # Try to import Copilot SDK once at init time
        try:
            from copilot import CopilotClient
            self._copilot_available = True
            self.logger.debug("GitHub Copilot SDK is available")
        except ImportError:
            self._copilot_available = False
            self.enabled = False
            self.logger.warning("GitHub Copilot SDK not installed, AI classification disabled")
    
    async def _get_client(self):
        """Get or initialize the Copilot client with timeout handling.
        
        Uses a singleton client to avoid repeated initialization overhead.
        Only initializes once - if initialization fails, subsequent calls
        return None to avoid repeated timeouts.
        
        Returns:
            CopilotClient instance or None if unavailable
        """
        # If we already attempted init and it failed, don't try again
        if self._client_init_attempted and not self._client_available:
            return None
        
        # If we have a working client, return it
        if self._client is not None:
            return self._client
        
        # Mark that we're attempting initialization
        self._client_init_attempted = True
        
        try:
            from copilot import CopilotClient
            
            self.logger.debug("Attempting to create CopilotClient instance...")
            client = CopilotClient()
            self.logger.debug("CopilotClient created successfully, attempting to start...")
            
            # Use asyncio.wait_for with a 10-second timeout for the start() call
            # The Copilot SDK's internal ping has its own timeout, but we add a wrapper
            try:
                await asyncio.wait_for(client.start(), timeout=10.0)
                self._client = client
                self._client_available = True
                self.logger.info("GitHub Copilot SDK client initialized successfully")
                return self._client
            except asyncio.TimeoutError:
                self.logger.error(
                    "GitHub Copilot SDK client.start() timed out after 10 seconds. "
                    "Copilot service may not be running, not authenticated, or not accessible. "
                    "Please verify: 1) Copilot agent is running 2) You're authenticated with GitHub Copilot"
                )
                self._client_available = False
                return None
            except Exception as e:
                import traceback
                self.logger.error(
                    "Failed to start GitHub Copilot SDK client: %s\nTraceback: %s",
                    str(e),
                    traceback.format_exc()
                )
                self._client_available = False
                return None
        
        except ImportError as ie:
            self.logger.error("GitHub Copilot SDK import failed: %s", str(ie))
            self._client_available = False
            return None
        except Exception as e:
            import traceback
            self.logger.error(
                "Unexpected error during Copilot client initialization: %s\nTraceback: %s",
                str(e),
                traceback.format_exc()
            )
            self._client_available = False
            return None
    
    def _build_prompt(
        self,
        columns: List[str],
        context: Optional[str] = None,
        table_description: Optional[str] = None,
        column_descriptions: Optional[Dict[str, str]] = None,
        column_metadata: Optional[Dict[str, Dict]] = None,
        all_table_columns: Optional[List[str]] = None,
    ) -> str:
        """Build the classification prompt for the AI.
        
        Args:
            columns: List of column names to classify.
            context: Optional context string (e.g., "SCHEMA.TABLE").
            table_description: Optional table comment from Oracle data dictionary.
            column_descriptions: Optional dict of column_name -> comment.
            column_metadata: Optional dict of column_name -> {data_type, length}.
            all_table_columns: Optional list of ALL columns in table (for sibling context).
            table_description: Optional table comment from Oracle data dictionary.
            column_descriptions: Optional dict of column_name -> comment.
        
        Returns:
            Formatted prompt string for AI classification.
        """
        # Build type descriptions section
        type_descriptions_text = ""
        if self.type_descriptions:
            type_lines = []
            for type_name in sorted(self.valid_types):
                desc = self.type_descriptions.get(type_name, "")
                if desc:
                    type_lines.append(f"  - {type_name}: {desc}")
                else:
                    type_lines.append(f"  - {type_name}")
            type_descriptions_text = "\n".join(type_lines)
        else:
            type_descriptions_text = ", ".join(sorted(self.valid_types))
        
        # Build columns list with optional descriptions and metadata
        columns_lines = []
        for col in columns:
            parts = [col]
            # Add column description if available
            col_desc = column_descriptions.get(col) if column_descriptions else None
            if col_desc:
                parts.append(f"description: {col_desc}")
            # Add column metadata (type/length) if available
            col_meta = column_metadata.get(col) if column_metadata else None
            if col_meta:
                dtype = col_meta.get('data_type', '')
                length = col_meta.get('length')
                if dtype and length:
                    parts.append(f"{dtype}({length})")
                elif dtype:
                    parts.append(dtype)
            
            if len(parts) > 1:
                columns_lines.append(f"  - {parts[0]} [{', '.join(parts[1:])}]")
            else:
                columns_lines.append(f"  - {col}")
        columns_list = "\n".join(columns_lines)
        
        # Build context section with table name and optional description
        context_section = ""
        if context:
            context_section = f"\nTable: {context}"
            if table_description:
                context_section += f"\nTable Description: {table_description}"
        
        # Build sibling columns section (other columns in same table for context)
        sibling_section = ""
        if all_table_columns:
            # Show other columns not being classified (for context)
            other_cols = [c for c in all_table_columns if c not in columns]
            if other_cols:
                # Limit to first 20 to avoid prompt bloat
                shown_cols = other_cols[:20]
                sibling_section = f"\nOther columns in table (for context): {', '.join(shown_cols)}"
                if len(other_cols) > 20:
                    sibling_section += f" ... and {len(other_cols) - 20} more"
        
        return f"""You are a database column classifier. Analyze each column name and classify it into the most appropriate type based on what the column likely contains.

Classification Types:
{type_descriptions_text}
{context_section}{sibling_section}

Columns to classify:
{columns_list}

Instructions:
1. USE THE TABLE NAME AND TABLE DESCRIPTION to understand the context of ambiguous column names:
   - A "NAME" column in a DOCUMENT_TYPE table likely stores document/file names -> file_name
   - A "NAME" column in a PERSON table likely stores person names -> person_name
   - A "NAME" column in a CITY_LU table likely stores city/address data -> address
2. USE COLUMN DESCRIPTIONS (if provided) as the primary guide for classification
3. USE COLUMN LENGTH as a hint: short columns (20-100 chars) are often names/identifiers, very long columns (1000+) are often general text
4. USE SIBLING COLUMNS for context: if table has FIRST_NAME, LAST_NAME, then a "NAME" column is likely person_name
5. Look at each column name and determine what kind of data it likely stores
6. Match it to the most specific type based on column name semantics AND table context
7. Examples:
   - FIRST_NAME, LAST_NAME, VETERAN_NAME -> person_name
   - ADDRESSLINE1, STREET, CITY, ZIP_CODE -> address
   - EMAIL_ADDRESS, USER_EMAIL -> email
   - FILE_NAME, DOCUMENT_NAME, or NAME in document-related tables -> file_name
8. Use "{self.default_type}" ONLY for columns that truly don't fit any specific category

Respond with ONLY a JSON object mapping column names to types. No explanation.
Example: {{"FIRST_NAME": "person_name", "STREET_ADDR": "address", "DOC_NAME": "file_name"}}

JSON classification:"""

    async def classify_columns_async(
        self,
        columns: List[str],
        context: Optional[str] = None,
        table_description: Optional[str] = None,
        column_descriptions: Optional[Dict[str, str]] = None,
        column_metadata: Optional[Dict[str, Dict]] = None,
        all_table_columns: Optional[List[str]] = None,
    ) -> Dict[str, str]:
        """Classify columns using AI (async version).
        
        Args:
            columns: List of column names to classify.
            context: Optional context string (e.g., "SCHEMA.TABLE").
            table_description: Optional table comment from Oracle data dictionary.
            column_descriptions: Optional dict of column_name -> comment.
            column_metadata: Optional dict of column_name -> {data_type, length}.
            all_table_columns: Optional list of ALL columns in table (for sibling context).
        
        Returns:
            Dictionary mapping column names to their classified types.
        """
        if not self.enabled or not columns:
            return {col: self.default_type for col in columns}
        
        prompt = self._build_prompt(
            columns, context, table_description, column_descriptions,
            column_metadata, all_table_columns
        )
        
        # Log the prompt at DEBUG level for troubleshooting
        self.logger.debug("AI classification prompt for %s:\n%s", context or "unknown", prompt)
        
        try:
            # Get or initialize the singleton Copilot client
            client = await self._get_client()
            
            if client is None:
                self.logger.debug("Copilot client not available, using default type")
                return {col: self.default_type for col in columns}
            
            try:
                session = await client.create_session()
                self.logger.debug("CopilotClient session created successfully")
                
                # Collect the response and track completion
                response_text = ""
                response_complete = asyncio.Event()
                last_content_time = [None]  # Track last content received
                
                def on_event(event):
                    nonlocal response_text
                    
                    event_type = type(event).__name__
                    self.logger.debug("Event received: %s", event_type)
                    
                    # Check if this is a completion/done event
                    if hasattr(event, 'type'):
                        if event.type in ('complete', 'done', 'end', 'is_complete'):
                            self.logger.debug("Stream completion event detected: %s", event.type)
                            response_complete.set()
                            return
                    
                    if hasattr(event, 'is_complete') and event.is_complete:
                        self.logger.debug("Stream marked as complete (is_complete=True)")
                        response_complete.set()
                        return
                    
                    # Try multiple ways to extract content from the event
                    event_content = None
                    
                    # Method 1: Check for 'content' attribute or property
                    if hasattr(event, 'content'):
                        event_content = getattr(event, 'content')
                        if event_content:
                            self.logger.debug("Found content via .content attribute")
                    
                    # Method 2: Check for 'delta' attribute (streaming responses)
                    elif hasattr(event, 'delta'):
                        event_content = getattr(event, 'delta')
                        if event_content:
                            self.logger.debug("Found content via .delta attribute")
                    
                    # Method 3: Check for 'message' attribute
                    elif hasattr(event, 'message'):
                        msg = getattr(event, 'message')
                        if isinstance(msg, dict) and 'content' in msg:
                            event_content = msg['content']
                        elif hasattr(msg, 'content'):
                            event_content = getattr(msg, 'content')
                        if event_content:
                            self.logger.debug("Found content via .message attribute")
                    
                    # Append content if found
                    if event_content:
                        response_text += str(event_content)
                        last_content_time[0] = asyncio.get_event_loop().time()
                        self.logger.debug("Content appended, total length: %d", len(response_text))
                
                session.on(on_event)
                self.logger.debug("Event handler registered")
                
                await session.send({"prompt": prompt})
                self.logger.debug("Prompt sent to session")
                
                # Wait for completion event OR timeout with no new content
                # Strategy: Wait up to 30 seconds total, but reset timer on each new event
                start_time = asyncio.get_event_loop().time()
                timeout_per_chunk = 2.0  # If no content for 2 seconds, assume complete
                max_total_timeout = 30.0  # But overall max of 30 seconds
                
                while True:
                    try:
                        # Wait for completion event
                        await asyncio.wait_for(response_complete.wait(), timeout=timeout_per_chunk)
                        self.logger.debug("Stream completion event received")
                        break
                    except asyncio.TimeoutError:
                        # Check if we've received any recent content
                        current_time = asyncio.get_event_loop().time()
                        elapsed = current_time - start_time
                        
                        if last_content_time[0] is None:
                            # No content received yet
                            if elapsed > 5.0:
                                self.logger.debug("No content received after 5 seconds, assuming empty response")
                                break
                        else:
                            # Content was received - check if it's been a while
                            time_since_last_content = current_time - last_content_time[0]
                            if time_since_last_content > timeout_per_chunk:
                                self.logger.debug(
                                    "No new content for %.2f seconds (total elapsed: %.2f), assuming stream complete",
                                    time_since_last_content, elapsed
                                )
                                break
                        
                        # Check overall timeout
                        if elapsed > max_total_timeout:
                            self.logger.debug("Reached maximum total timeout of %.2f seconds", max_total_timeout)
                            break
                
                self.logger.debug("Response collection complete, response_text length: %d", len(response_text))
                
                await session.destroy()
                self.logger.debug("Session destroyed")
                
            finally:
                # Don't close the client - keep it for reuse
                pass
            
            # Log the AI response for troubleshooting
            self.logger.debug("AI response for %s:\n%s", context or "unknown", response_text)
            
            return self._parse_response(response_text, columns)
        
        except Exception as e:
            import traceback
            self.logger.warning(
                "AI classification failed: %s. Traceback: %s. Using default type.",
                str(e),
                traceback.format_exc(),
            )
            return {col: self.default_type for col in columns}
    
    def classify_columns(
        self,
        columns: List[str],
        context: Optional[str] = None,
        table_description: Optional[str] = None,
        column_descriptions: Optional[Dict[str, str]] = None,
        column_metadata: Optional[Dict[str, Dict]] = None,
        all_table_columns: Optional[List[str]] = None,
    ) -> Dict[str, str]:
        """Classify columns using AI (sync wrapper).
        
        This method wraps the async classification for use in sync code.
        
        Args:
            columns: List of column names to classify.
            context: Optional context string (e.g., "SCHEMA.TABLE").
            table_description: Optional table comment from Oracle data dictionary.
            column_descriptions: Optional dict of column_name -> comment.
            column_metadata: Optional dict of column_name -> {data_type, length}.
            all_table_columns: Optional list of ALL columns in table (for sibling context).
        
        Returns:
            Dictionary mapping column names to their classified types.
        """
        if not self.enabled or not columns:
            return {col: self.default_type for col in columns}
        
        try:
            # Check if we're already in an async context
            try:
                asyncio.get_running_loop()
                # Already in async context - cannot nest event loops
                self.logger.debug("Already in async context, using default classification")
                return {col: self.default_type for col in columns}
            except RuntimeError:
                # No running loop - safe to create one
                pass
            
            # Create new event loop for this call
            loop = asyncio.new_event_loop()
            try:
                asyncio.set_event_loop(loop)
                return loop.run_until_complete(
                    self.classify_columns_async(
                        columns, context, table_description, column_descriptions,
                        column_metadata, all_table_columns
                    )
                )
            finally:
                # Always clean up the loop
                try:
                    loop.run_until_complete(loop.shutdown_asyncgens())
                except Exception:
                    pass
                loop.close()
                asyncio.set_event_loop(None)
        except Exception as e:
            import traceback
            self.logger.warning(
                "AI classification failed: %s. Traceback: %s. Using default type.",
                str(e),
                traceback.format_exc(),
            )
            return {col: self.default_type for col in columns}
    
    def _parse_response(
        self,
        response: str,
        columns: List[str],
    ) -> Dict[str, str]:
        """Parse AI response and extract classifications.
        
        Args:
            response: Raw AI response text.
            columns: Original list of columns (for fallback).
        
        Returns:
            Dictionary mapping column names to their classified types.
        """
        # Initialize with defaults
        result = {col: self.default_type for col in columns}
        
        if not response or not response.strip():
            return result
        
        # Build lookup map for case-insensitive column matching
        column_lookup = {col.upper(): col for col in columns}
        
        try:
            # Extract JSON from response (AI may include extra text)
            response = response.strip()
            start_idx = response.find('{')
            end_idx = response.rfind('}')
            
            if start_idx == -1 or end_idx == -1 or end_idx <= start_idx:
                return result
            
            json_str = response[start_idx:end_idx + 1]
            parsed = json.loads(json_str)
            
            if not isinstance(parsed, dict):
                return result
            
            for col, type_name in parsed.items():
                col_upper = col.upper()
                original_col = column_lookup.get(col_upper)
                
                if original_col is None:
                    continue
                    
                if type_name in self.valid_types:
                    result[original_col] = type_name
                else:
                    self.logger.debug(
                        "AI suggested invalid type '%s' for column '%s', using default",
                        type_name,
                        original_col,
                    )
                    
        except json.JSONDecodeError as e:
            self.logger.debug("Failed to parse AI response as JSON: %s", e)
        except Exception as e:
            self.logger.debug("Error parsing AI response: %s", e)
        
        return result
    
    def detect_chronological_column(
        self,
        columns: List[str],
        context: Optional[str] = None,
        table_description: Optional[str] = None,
        column_descriptions: Optional[Dict[str, str]] = None,
        column_metadata: Optional[Dict[str, Dict]] = None,
    ) -> Optional[str]:
        """Detect chronological/date column using AI semantic analysis.
        
        Analyzes column names to identify suitable columns for chronological
        record ordering (creation dates, modification timestamps, etc.).
        
        Args:
            columns: List of column names to analyze.
            context: Optional context string (e.g., "SCHEMA.TABLE").
            table_description: Optional table comment from Oracle data dictionary.
            column_descriptions: Optional dict of column_name -> comment.
            column_metadata: Optional dict of column_name -> {data_type, length}.
        
        Returns:
            Column name suitable for chronological ordering, or None if not found.
        """
        if not self.enabled or not columns:
            return None
        
        if not self._copilot_available:
            self.logger.debug("GitHub Copilot SDK not available, cannot detect chronological column")
            return None
        
        # Build context section
        context_section = ""
        if context:
            context_section = f"Table: {context}\n"
            if table_description:
                context_section += f"Table Description: {table_description}\n"
        
        # Build columns list with metadata
        columns_lines = []
        for col in columns:
            parts = [col]
            col_desc = column_descriptions.get(col) if column_descriptions else None
            if col_desc:
                parts.append(f"description: {col_desc}")
            col_meta = column_metadata.get(col) if column_metadata else None
            if col_meta:
                dtype = col_meta.get('data_type', '')
                length = col_meta.get('length')
                if dtype and length:
                    parts.append(f"{dtype}({length})")
                elif dtype:
                    parts.append(dtype)
            
            if len(parts) > 1:
                columns_lines.append(f"  - {parts[0]} [{', '.join(parts[1:])}]")
            else:
                columns_lines.append(f"  - {col}")
        columns_list = "\n".join(columns_lines)
        
        prompt = f"""You are a database column expert. Analyze the columns below and identify which column is most suitable for chronological record ordering (e.g., creation date, modification timestamp, sequence number).

{context_section}
Columns to analyze:
{columns_list}

Instructions:
1. Identify columns that represent dates, timestamps, or sequence identifiers suitable for ordering records chronologically
2. Look for columns with names containing: CREATED, TIMESTAMP, MODIFIED, UPDATED, START_DT, INSERT, SEQUENCE, CREATED_DATE, etc.
3. Use data type hints (if provided): DATE, TIMESTAMP, NUMBER (for sequence), etc.
4. Use column descriptions (if provided) to understand the column's purpose
5. Return ONLY the column name of the single best chronological column for ordering records oldest-to-newest
6. If no suitable column exists, respond with only "NONE"
7. Return ONLY the column name or "NONE", no explanation or JSON

Example responses:
- CREATED_DT
- CREATED_TIMESTAMP
- INSERT_DATE
- SEQUENCE_ID
- NONE

Column name or NONE:"""

        # Log the full prompt at DEBUG level for troubleshooting
        self.logger.debug("AI chronological detection prompt for %s:\n%s", context or "unknown", prompt)
        
        try:
            # Use thread-safe event loop handling
            result = self._run_async_safe(self._detect_chronological_async(prompt, columns))
            return result
        except RuntimeError as e:
            if "Event loop is closed" in str(e):
                self.logger.warning(
                    "Event loop closed during chronological detection - Copilot SDK may have issues. "
                    "AI chronological detection temporarily disabled until next run."
                )
            else:
                self.logger.debug("AI chronological detection failed: %s", str(e))
            return None
        except Exception as e:
            self.logger.debug("AI chronological detection failed: %s", str(e))
            return None
    
    def _run_async_safe(self, coro):
        """Run an async coroutine safely in a multi-threaded context.
        
        Handles the case where asyncio.run() might fail due to existing event loops
        or when called from a subprocess.
        """
        try:
            # Check if we're in an async context
            try:
                asyncio.get_running_loop()
                # We're in an async context - this shouldn't happen in scheduler subprocess
                self.logger.warning("Already in async context, cannot nest event loops")
                return None
            except RuntimeError:
                # Not in async context - safe to create a new event loop
                pass
            
            # Try to create and run an event loop
            try:
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                try:
                    return loop.run_until_complete(coro)
                finally:
                    # Clean up properly to avoid "Event loop is closed" errors
                    try:
                        # Cancel all remaining tasks
                        pending = asyncio.all_tasks(loop)
                        for task in pending:
                            task.cancel()
                        # Run the loop one more time to let cancellations propagate
                        if pending:
                            loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                    except Exception:
                        pass
                    finally:
                        loop.close()
                        asyncio.set_event_loop(None)
            except RuntimeError as e:
                if "Event loop is closed" in str(e) or "cannot be reused" in str(e):
                    self.logger.warning(
                        "Event loop issue in async operation: %s. "
                        "Skipping async classification to allow validation to continue.", str(e)
                    )
                    return None
                raise
        except Exception as e:
            import traceback
            self.logger.warning(
                "Failed to run async operation safely: %s. Traceback: %s",
                str(e), traceback.format_exc()
            )
            return None
    
    async def _detect_chronological_async(
        self,
        prompt: str,
        columns: List[str],
    ) -> Optional[str]:
        """Async helper for chronological column detection."""
        try:
            # Get or initialize the singleton Copilot client
            client = await self._get_client()
            
            if client is None:
                self.logger.debug("Copilot client not available for chronological detection")
                return None
            
            session = await client.create_session()
            self.logger.debug("CopilotClient session created for chronological detection")
            response_text = ""
            response_complete = asyncio.Event()
            last_content_time = [None]
            
            def on_event(event):
                nonlocal response_text
                
                event_type = type(event).__name__
                self.logger.debug("Chrono event received: %s", event_type)
                
                # Check for completion signals
                if hasattr(event, 'type'):
                    if event.type in ('complete', 'done', 'end', 'is_complete'):
                        self.logger.debug("Chrono stream completion signal: %s", event.type)
                        response_complete.set()
                        return
                
                if hasattr(event, 'is_complete') and event.is_complete:
                    self.logger.debug("Chrono stream marked complete")
                    response_complete.set()
                    return
                
                # Extract content
                event_content = None
                
                if hasattr(event, 'content'):
                    event_content = getattr(event, 'content')
                elif hasattr(event, 'delta'):
                    event_content = getattr(event, 'delta')
                elif hasattr(event, 'message'):
                    msg = getattr(event, 'message')
                    if isinstance(msg, dict) and 'content' in msg:
                        event_content = msg['content']
                    elif hasattr(msg, 'content'):
                        event_content = getattr(msg, 'content')
                
                if event_content:
                    response_text += str(event_content)
                    last_content_time[0] = asyncio.get_event_loop().time()
                    self.logger.debug("Chrono content appended, total: %d", len(response_text))
            
            session.on(on_event)
            await session.send({"prompt": prompt})
            self.logger.debug("Chronological detection prompt sent")
            
            # Wait for complete response with same strategy as classification
            start_time = asyncio.get_event_loop().time()
            timeout_per_chunk = 2.0
            max_total_timeout = 30.0
            
            while True:
                try:
                    await asyncio.wait_for(response_complete.wait(), timeout=timeout_per_chunk)
                    self.logger.debug("Chrono: Stream completion event received")
                    break
                except asyncio.TimeoutError:
                    current_time = asyncio.get_event_loop().time()
                    elapsed = current_time - start_time
                    
                    if last_content_time[0] is None:
                        if elapsed > 5.0:
                            self.logger.debug("Chrono: No content after 5 seconds")
                            break
                    else:
                        time_since_last = current_time - last_content_time[0]
                        if time_since_last > timeout_per_chunk:
                            self.logger.debug("Chrono: No new content for %.2f seconds", time_since_last)
                            break
                    
                    if elapsed > max_total_timeout:
                        self.logger.debug("Chrono: Max total timeout reached")
                        break
            
            await session.destroy()
            
            # Log the raw AI response for troubleshooting
            self.logger.debug("AI chronological detection response (raw):\n%s", response_text)
            
            # Parse response
            response_text_normalized = response_text.strip().upper()
            
            # Build lookup for case-insensitive matching
            column_lookup = {col.upper(): col for col in columns}
            
            if response_text_normalized == "NONE" or not response_text_normalized:
                self.logger.debug("AI result: No suitable chronological column found (NONE)")
                return None
            
            # Check if response is one of the columns
            if response_text_normalized in column_lookup:
                detected_col = column_lookup[response_text_normalized]
                self.logger.debug("AI result: Detected chronological column '%s' for ordering", detected_col)
                return detected_col
            
            self.logger.debug("AI result: Response '%s' does not match any available columns", response_text_normalized)
            return None
                
        except Exception as e:
            import traceback
            self.logger.debug("Error in chronological detection: %s. Traceback: %s", str(e), traceback.format_exc())
            return None
