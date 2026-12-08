import csv
import pdfplumber
import re
from pathlib import Path
from decimal import Decimal, InvalidOperation
from datetime import datetime
from typing import List, Optional, Union, IO

from src.parser.models import ParsedData, ParsedInvestmentTransaction, ParsedAccountInfo, SecurityType, classify_security_type, clean_decimal, StatementParseError, reconcile_equity_qty_price
from src.logging_config import get_logger

logger = get_logger(__name__)

def _parse_date(date_str: str, year: Optional[str] = None) -> Optional[datetime.date]:
    """Parses a date string like 'MM/DD' or 'MM/DD/YY'."""
    if not date_str or not isinstance(date_str, str):
        return None
    date_str = date_str.strip()

    # Try with year if provided
    if year and '/' in date_str and date_str.count('/') == 1:
        # MM/DD format, append year
        date_str = f"{date_str}/{year}"

    # Try different date formats
    for fmt in ("%m/%d/%Y", "%m/%d/%y"):
        try:
            return datetime.strptime(date_str, fmt).date()
        except ValueError:
            continue

    logger.warning(f"Could not parse date: {date_str} (year={year})")
    return None

def _normalize_transaction_type(category: str, amount: Optional[Decimal] = None) -> str:
    """
    Normalize Schwab transaction types to standard format.

    Standard types:
    - BUY: Purchase of securities
    - SELL: Sale of securities
    - DIVIDEND: Dividend payments
    - INTEREST: Interest income (credit)
    - FEE: Fees and charges, incl. interest CHARGED (debit)
    - TRANSFER: Deposits, withdrawals, fund transfers
    - OTHER: Corporate actions, adjustments, etc.

    Interest direction follows the SIGNED amount: a charge is a cash debit, income
    a credit. The replay encodes direction by type (INTEREST always credits), so
    an interest charge must map to a debit type (FEE).
    """
    category_lower = category.lower()

    # Buy transactions
    if 'purchase' in category_lower or 'buy' in category_lower:
        return "BUY"

    # Sell transactions
    if 'sale' in category_lower or 'sell' in category_lower:
        return "SELL"

    # Dividend
    if 'dividend' in category_lower:
        return "DIVIDEND"

    # Interest
    if 'interest' in category_lower:
        # Charge (negative amount) -> FEE (debit); income -> INTEREST (credit).
        # Fall back to charge wording when the amount is unavailable.
        if (amount is not None and amount < 0) or 'margin interest' in category_lower:
            return "FEE"
        return "INTEREST"

    # Expiration
    if 'expir' in category_lower:
        return "EXPIRATION"

    # Fee
    if 'fee' in category_lower:
        return "FEE"

    # Transfers (deposits, withdrawals)
    if 'withdrawal' in category_lower:
        return "TRANSFER_OUT"
    if 'deposit' in category_lower:
        return "TRANSFER_IN"
    if 'transfer' in category_lower:
        return "TRANSFER_OUT"  # MoneyLink Transfer — all observed data is outgoing

    # Corporate actions and other
    return "OTHER"

def _is_stock_split(*labels: str) -> bool:
    """True when a row's category/action labels mark a stock split.

    PDF: category "Other Activity", action "Stock Split" (pdfplumber drops the
    space: "StockSplit"). CSV: action "Stock Split".
    """
    return any('split' in (label or '').lower() for label in labels)


def _build_split_transaction(
    parsed_date: datetime.date,
    symbol_raw: str,
    description: str,
    quantity_str: str,
) -> Optional[ParsedInvestmentTransaction]:
    """Build a SPLIT row from a Schwab stock-split line.

    Schwab reports a split as the number of shares *added* ("Stock Split SOXX
    10.0000" for a 3:1 split of 5 shares), with no ratio and no cash amount. The
    split is carried as ``quantity`` = shares added (negative for a reverse
    split); the replay engines turn that into a ratio from the position held at
    the time (see ``split_multiplier``). Returns None when the ticker or share
    count is missing.
    """
    ticker_match = re.match(r'^([A-Z]{1,5})\b', (symbol_raw or '').strip())
    shares_added = clean_decimal(quantity_str)
    if not ticker_match or not shares_added:
        return None
    symbol = ticker_match.group(1)
    security_type = classify_security_type(symbol)
    return ParsedInvestmentTransaction(
        transaction_date=parsed_date,
        transaction_type="SPLIT",
        symbol=symbol,
        api_symbol=_format_api_symbol(symbol, description, security_type),
        description=f"STOCK SPLIT {shares_added:+} SHARES {description}".strip(),
        quantity=shares_added,
        price_per_share=None,
        total_amount=Decimal('0'),
        security_type=security_type,
    )


def _extract_symbol(symbol_cusip: str, category: str) -> Optional[str]:
    """
    Extract underlying ticker symbol from Symbol/CUSIP column for Schwab statements.

    Returns just the ticker symbol (e.g., "SPY", "MARA", "AAPL") for both stocks and options.
    """
    if not symbol_cusip or not symbol_cusip.strip():
        return None

    # Only extract symbols for buy/sell/expiration transactions
    normalized_type = _normalize_transaction_type(category)
    if normalized_type not in ["BUY", "SELL", "EXPIRATION"]:
        return None

    symbol_cusip = symbol_cusip.strip()

    # Extract ticker from first line (may contain multiple lines or date info)
    first_line = symbol_cusip.split('\n')[0].strip() if '\n' in symbol_cusip else symbol_cusip

    # Match just the ticker (letters before any numbers/dates)
    ticker_match = re.match(r'^([A-Z]{1,5})', first_line)
    if ticker_match:
        return ticker_match.group(1)
    else:
        return first_line if first_line else None

def _format_api_symbol(symbol: str, description: str, security_type: Optional[SecurityType]) -> Optional[str]:
    """
    Format symbol for yfinance API calls.

    For stocks: Just returns the ticker (e.g., "AAPL")
    For options: Returns OCC format (e.g., "SPY240517P00500000")

    OCC format: TICKER + YYMMDD + C/P + 8-digit strike price
    Strike price is padded to 8 digits with 3 decimal places (multiply by 1000)
    Example: SPY $500 PUT expiring 05/17/24 → SPY240517P00500000
    """
    if not symbol:
        return None

    # For stocks, just return the ticker
    if security_type != SecurityType.OPTION:
        return symbol

    # For options, build OCC format
    if not description:
        return None

    desc_upper = description.upper()

    # Try standard Schwab format first: "CALL ... $STRIKE EXP MM/DD/YY"
    expiry_match = re.search(r'EXP\s*(\d{2}/\d{2}/\d{2})', description)
    if expiry_match:
        option_type = "C" if desc_upper.startswith("CALL") else "P"

        expiry = expiry_match.group(1)
        try:
            expiry_date = datetime.strptime(expiry, "%m/%d/%y")
            expiry_formatted = expiry_date.strftime("%y%m%d")
        except ValueError:
            return None

        strike_match = re.search(r'\$(\d+(?:\.\d{2})?)', description)
        if not strike_match:
            return None

        strike = strike_match.group(1)
        try:
            strike_float = float(strike)
            strike_int = int(strike_float * 1000)
            strike_formatted = f"{strike_int:08d}"
        except ValueError:
            return None

        return f"{symbol}{expiry_formatted}{option_type}{strike_formatted}"

    # Try TDA-migrated format: "(TICKER Mon DD YYYY STRIKE.0 Call/Put) @PRICE"
    tda_match = re.search(
        r'\(([A-Z]{1,5})\s+([A-Z][a-z]{2})\s+(\d{1,2})\s+(\d{4})\s+([\d.]+)\s+(Call|Put)\)',
        description
    )
    if tda_match:
        month_str = tda_match.group(2)
        day = tda_match.group(3)
        year = tda_match.group(4)
        strike = tda_match.group(5)
        option_type = "C" if tda_match.group(6) == "Call" else "P"

        try:
            expiry_date = datetime(int(year), datetime.strptime(month_str, "%b").month, int(day))
            expiry_formatted = expiry_date.strftime("%y%m%d")
        except ValueError:
            return None

        try:
            strike_float = float(strike)
            strike_int = int(strike_float * 1000)
            strike_formatted = f"{strike_int:08d}"
        except ValueError:
            return None

        return f"{symbol}{expiry_formatted}{option_type}{strike_formatted}"

    # Try descriptive format: "... TICKER MON DD YYYY STRIKE CALL/PUT"
    # Matches: "APPLE INC JAN 19 2024 180 CALL" or "EXPIRED WORTHLESS — AAPL JAN 19 2024 180 CALL"
    desc_match = re.search(
        re.escape(symbol) + r'\s+([A-Z]{3})\s+(\d{1,2})\s+(\d{4})\s+(\d+(?:\.\d+)?)\s+(CALL|PUT)',
        desc_upper
    )
    if desc_match:
        month_str = desc_match.group(1).capitalize()
        day = desc_match.group(2)
        year = desc_match.group(3)
        strike = desc_match.group(4)
        option_type = "C" if desc_match.group(5) == "CALL" else "P"

        try:
            expiry_date = datetime(int(year), datetime.strptime(month_str, "%b").month, int(day))
            expiry_formatted = expiry_date.strftime("%y%m%d")
        except ValueError:
            return None

        try:
            strike_float = float(strike)
            strike_int = int(strike_float * 1000)
            strike_formatted = f"{strike_int:08d}"
        except ValueError:
            return None

        return f"{symbol}{expiry_formatted}{option_type}{strike_formatted}"

    logger.warning(f"Option transaction but could not format API symbol from: {description[:100]}")
    return None

def _build_fee_description_from_text(description: str, parent_type: str, parent_amount: Decimal) -> str:
    """Extract fee details from description text for the split fee transaction.

    Includes parent transaction context (type + gross amount) so that fees from
    different trades on the same day/symbol produce distinct hashes even when
    the fee amounts are identical.
    """
    parts = []
    for match in re.finditer(r'(Commission|ExchangeProcessingFee|Exchange Processing Fee|Regulatory Fee)[:\s$]*([\d.]+)', description):
        label = match.group(1).strip()
        amount = match.group(2)
        parts.append(f"{label} ${amount}")
    detail = "; ".join(parts) if parts else "Trading fees"
    return f"{detail} ({parent_type} {parent_amount})"

def _extract_fee_from_description(description: str) -> Decimal:
    """Extract total fee amount from TD Ameritrade-style description text."""
    total = Decimal('0')
    for match in re.finditer(r'(?:Commission/Fee|Commission|Regulatory Fee|Exchange Processing Fee)\s+([\d.]+)', description):
        try:
            total += Decimal(match.group(1))
        except InvalidOperation:
            pass
    return total

# Boundary sits this far left of a left-aligned column's header word x0, so the
# column's text (which left-aligns to that x0) falls cleanly inside the cell.
_TEXT_COLUMN_MARGIN = 4

# Fallback boundaries if a header word can't be located (legacy/static values).
_FALLBACK_BOUNDARIES = {
    "Date": 16, "Category": 45, "Action": 98, "CUSIP": 178, "Description": 252,
}


def _compute_vertical_lines(page, header_line) -> List[float]:
    """Build the activity-table column boundaries from the header word positions.

    Schwab renders different statements with a few-pixel horizontal shift, and the
    transaction data left-aligns exactly to its column header (e.g. tickers start
    at the "Symbol/CUSIP" header x0, company names at the "Description" header x0).
    Hardcoded absolute boundaries therefore clip a leading glyph into the
    neighbouring cell on the shifted statements (#79). Anchoring the five left,
    text-aligned boundaries to their header word x0 makes them track the shift.

    The five right, numeric columns are right-aligned and shift the other way, so
    their tuned offsets are kept as-is.
    """
    words = [
        w for w in page.extract_words(x_tolerance=1.5)
        if header_line["top"] - 2 <= w["top"] <= header_line["bottom"] + 2
    ]
    first_x0 = {}
    for w in words:
        first_x0.setdefault(w["text"], w["x0"])

    def left_edge(label: str) -> float:
        # exact header word, else any word containing the label, else static fallback
        x0 = first_x0.get(label)
        if x0 is None:
            x0 = next((w["x0"] for w in words if label in w["text"]), None)
        return (x0 - _TEXT_COLUMN_MARGIN) if x0 is not None else _FALLBACK_BOUNDARIES[label]

    return [
        left_edge("Date"),
        left_edge("Category"),
        left_edge("Action"),
        left_edge("CUSIP"),        # Symbol/CUSIP column
        left_edge("Description"),
        442,    # Before Quantity (right-aligned numeric; tuned)
        512,    # Before Price/per Share
        570,    # Before Charges/Interest
        630,    # Before Amount
        712,    # Before Gain/Loss
        header_line["x1"],  # End of row
    ]


def parse_statement(file_source: Union[Path, IO[bytes]]) -> ParsedData:
    """Parses a Schwab PDF statement using table-based extraction."""
    logger.info("Parsing investment transaction data from Schwab statement...")
    investment_transactions: List[ParsedInvestmentTransaction] = []
    account_info: Optional[ParsedAccountInfo] = None

    # Statement year for date parsing
    statement_year = None

    # Table tracking variables per page
    page_horizontal_lines = {}  # Map page_num to list of y-positions
    page_end_markers = {}  # Track y-position of end markers per page
    vertical_lines = []
    activity_tables = []
    tracking_activity = False

    with pdfplumber.open(file_source) as pdf:
        # Extract account number and year from all pages
        for page in pdf.pages:
            lines = page.extract_text_lines()
            for line in lines:
                line_text = line['text']

                # Look for account number pattern directly (format: 4938-9145)
                if not account_info:
                    match = re.search(r'\b(\d{4})-(\d{4})\b', line_text)
                    if match:
                        account_number = match.group(2)
                        account_info = ParsedAccountInfo(account_number_last4=account_number)
                        logger.debug(f"Found account number ending in: {account_number}")

                # Extract year - look for pattern like "May1-31,2024" or "Statement Period ... 2024"
                # Just search for a 4-digit year in any line near the top
                if not statement_year:
                    year_match = re.search(r'(19\d{2}|20\d{2})', line_text)
                    if year_match:
                        statement_year = year_match.group(1)
                        logger.debug(f"Found statement year: {statement_year}")

        # Process each page for Transaction Details tables
        for page_num, page in enumerate(pdf.pages):
            lines = page.extract_text_lines()

            for i, line in enumerate(lines):
                line_text = line['text'].strip()

                # Detect "Transaction Details" section start
                if line_text == "Transaction Details":
                    tracking_activity = True
                    logger.debug(f"Page {page_num + 1}: Found Transaction Details section")
                    continue

                # Detect table header and set up column boundaries
                if tracking_activity and "Date" in line_text and "Category" in line_text and "CUSIP" in line_text:
                    # Header found - derive boundaries from the header word positions
                    # so they track Schwab's per-statement horizontal shift (#79).
                    if not vertical_lines:  # Only set once
                        vertical_lines = _compute_vertical_lines(page, line)
                        logger.debug(f"Page {page_num + 1}: Set up column boundaries: {[f'{v:.1f}' for v in vertical_lines]}")
                    continue

                # Collect transaction line positions
                # Lines can start with:
                # 1. Date (MM/DD) - first transaction of the day
                # 2. Category (Purchase, Sale, Interest, etc.) - subsequent transactions
                if tracking_activity and vertical_lines:
                    # Check if line starts with date OR with a known category
                    is_transaction_line = False

                    # Check for date at start
                    if re.match(r'^\d{2}/\d{2}\s+', line_text):
                        is_transaction_line = True

                    # Check for category at start (for transactions without dates)
                    category_patterns = ['Purchase', 'Sale', 'Buy', 'Sell', 'Interest', 'Dividend',
                                       'Fee', 'Deposit', 'Withdrawal', 'Transfer']
                    for pattern in category_patterns:
                        if line_text.startswith(pattern):
                            is_transaction_line = True
                            break

                    if is_transaction_line:
                        # Skip lines that are clearly continuations (commission/fee lines)
                        if not line_text.startswith('Commission') and not re.match(r'^[A-Z]\s+Commission', line_text):
                            if page_num not in page_horizontal_lines:
                                page_horizontal_lines[page_num] = []
                            page_horizontal_lines[page_num].append(line['top'])
                            logger.debug(f"Page {page_num + 1}: Collected transaction line at y={line['top']:.1f}")

                # Detect end of Transaction Details section
                # End markers: page number like "3 of 6" or "TotalTransactions" summary line
                if tracking_activity:
                    # Check for page number (e.g., "3of6" or "3 of 6")
                    is_page_number = re.match(r'^\d+\s*of\s*\d+$', line_text.replace(" ", ""))
                    # Check for Total Transactions line
                    is_total_line = "TotalTransactions" in line_text.replace(" ", "") or line_text.startswith("Total Transactions")

                    if is_page_number or is_total_line:
                        # Store the y-position of the end marker
                        page_end_markers[page_num] = line['top']
                        tracking_activity = False
                        logger.debug(f"Page {page_num + 1}: End of Transaction Details section at y={line['top']:.1f}: {line_text}")
                        continue

        # Build tables for each page
        for page_num, horizontal_lines in page_horizontal_lines.items():
            if not horizontal_lines or not vertical_lines:
                continue

            page = pdf.pages[page_num]
            horizontal_lines_sorted = sorted(horizontal_lines)

            # Use end marker position if available, otherwise use padding
            if page_num in page_end_markers:
                # Use end marker position as final boundary
                end_boundary = page_end_markers[page_num]
                logger.debug(f"Page {page_num + 1}: Using end marker at y={end_boundary:.1f} as final boundary")
            else:
                # Fall back to padding calculation
                if len(horizontal_lines_sorted) > 1:
                    avg_row_height = (horizontal_lines_sorted[-1] - horizontal_lines_sorted[0]) / len(horizontal_lines_sorted)
                    padding = avg_row_height * 3  # Enough for multi-line transactions
                else:
                    padding = 50
                end_boundary = horizontal_lines_sorted[-1] + padding
                logger.debug(f"Page {page_num + 1}: No end marker, using padding. Final boundary at y={end_boundary:.1f}")

            horizontal_lines_sorted.append(end_boundary)

            # Build table cells
            cells = []
            for h in range(len(horizontal_lines_sorted) - 1):
                for v in range(len(vertical_lines) - 1):
                    cells.append([vertical_lines[v], horizontal_lines_sorted[h],
                                vertical_lines[v+1], horizontal_lines_sorted[h+1]])

            # Create table
            table = pdfplumber.table.Table(page, tuple(cells))
            activity_tables.append(table)
            logger.info(f"Page {page_num + 1}: Created table with {len(cells)} cells, {len(horizontal_lines_sorted)-1} rows")

        # Extract data from all activity tables
        all_rows = []
        logger.info(f"Total activity tables created: {len(activity_tables)}")
        for idx, table in enumerate(activity_tables):
            try:
                extracted = table.extract()
                logger.info(f"Table {idx + 1}: extracted {len(extracted)} rows")
                if extracted:
                    logger.debug(f"Sample row: {extracted[0]}")
                all_rows.extend(extracted)
            except Exception as e:
                logger.error(f"Error extracting table {idx + 1}: {e}")

        logger.info(f"Extracted {len(all_rows)} total rows from {len(activity_tables)} activity tables")

        # Process rows to create transactions
        # Columns: Date | Category | Action | Symbol/CUSIP | Description | Quantity | Price/Rate | Charges/Interest | Amount | Gain/Loss
        skip_reasons = {"empty": 0, "too_few_cols": 0, "no_date": 0, "date_parse_fail": 0, "no_amount": 0, "parse_error": 0}
        current_date = None  # Track last seen date for transactions without dates

        for row_idx, row in enumerate(all_rows):
            if not row:
                skip_reasons["empty"] += 1
                continue

            logger.debug(f"Row {row_idx}: {len(row)} columns: {[str(c)[:30] if c else 'None' for c in row]}")

            if len(row) < 9:  # Need at least 9 columns
                skip_reasons["too_few_cols"] += 1
                continue

            try:
                # Parse columns
                date_str = str(row[0]).strip() if row[0] else ''
                category = str(row[1]).strip() if row[1] else ''
                action = str(row[2]).strip() if row[2] else ''  # Usually empty
                symbol_cusip = str(row[3]).strip() if row[3] else ''
                description = str(row[4]).strip() if row[4] else ''
                quantity_str = str(row[5]).strip() if row[5] else ''
                price_str = str(row[6]).strip() if row[6] else ''
                charges_str = str(row[7]).strip() if row[7] else ''
                amount_str = str(row[8]).strip() if row[8] else ''
                # Skip gain/loss (row[9])

                # Check if row has a date or uses previous date
                # Extract just the MM/DD portion if present
                date_match = re.match(r'^(\d{2}/\d{2})', date_str)
                if date_match:
                    # Has a date - parse it
                    clean_date_str = date_match.group(1)
                    parsed_date = _parse_date(clean_date_str, statement_year)
                    if not parsed_date:
                        skip_reasons["date_parse_fail"] += 1
                        continue
                    current_date = parsed_date
                else:
                    # No date - use current_date
                    if not current_date:
                        skip_reasons["no_date"] += 1
                        logger.warning(f"Row {row_idx} skipped - no date and no previous date set")
                        continue
                    parsed_date = current_date

                # Stock split: shares added, no cash amount — would otherwise
                # fall through to OTHER and be dropped for having no amount.
                if _is_stock_split(category, action):
                    split_txn = _build_split_transaction(parsed_date, symbol_cusip, description, quantity_str)
                    if split_txn is None:
                        raise StatementParseError(
                            f"Row {row_idx}: stock split missing ticker or share count "
                            f"(symbol='{symbol_cusip}', quantity='{quantity_str}')"
                        )
                    investment_transactions.append(split_txn)
                    logger.debug(f"Parsed: {parsed_date} | SPLIT | {split_txn.symbol} | +{split_txn.quantity} shares")
                    continue

                # Normalize transaction type (signed amount resolves interest
                # charge vs income — see _normalize_transaction_type).
                transaction_type = _normalize_transaction_type(category, clean_decimal(amount_str))

                # Extract symbol (only for BUY/SELL) - just the underlying ticker
                symbol = _extract_symbol(symbol_cusip, category)

                # Set security_type for BUY/SELL/EXPIRATION
                # Detect options by checking description for CALL/PUT
                security_type = None
                if transaction_type in ["BUY", "SELL", "EXPIRATION"] and symbol:
                    desc_upper = description.upper() if description else ""
                    if transaction_type == "EXPIRATION":
                        # Expirations are always options; CALL/PUT appears anywhere in description
                        is_option = "CALL" in desc_upper or "PUT" in desc_upper
                    else:
                        # BUY/SELL: description starts with CALL/PUT and contains "EXP"
                        is_option = (desc_upper.startswith("CALL") or desc_upper.startswith("PUT")) and "EXP" in desc_upper
                    security_type = classify_security_type(symbol, is_option=is_option)

                # Format API symbol for yfinance (stocks and options)
                api_symbol = _format_api_symbol(symbol, description, security_type) if symbol else None

                # Parse numeric fields (#71: robust cleaner handles '$ (…)' etc.)
                clean_quantity = clean_decimal(quantity_str)
                clean_price = clean_decimal(price_str)
                clean_fee = clean_decimal(charges_str) or Decimal('0')
                clean_amount = clean_decimal(amount_str)

                # #71: a share-trade row must carry quantity, price, AND amount — a
                # null here is a real BUY/SELL/REINVESTMENT that parsed wrong, so
                # fail the whole (atomic) statement rather than persist a corrupt
                # holding. Other rows with no usable amount are benign
                # non-transaction/boilerplate rows (e.g. legal disclaimers with a
                # date-like cell) — skip them.
                if transaction_type in ("BUY", "SELL", "REINVESTMENT"):
                    missing = [
                        name for name, val in (
                            ("quantity", clean_quantity),
                            ("price", clean_price),
                            ("amount", clean_amount),
                        ) if val is None
                    ]
                    if missing:
                        raise StatementParseError(
                            f"Row {row_idx}: {transaction_type} {symbol or 'N/A'} missing "
                            f"required field(s): {', '.join(missing)} "
                            f"(quantity='{quantity_str}', price='{price_str}', amount='{amount_str}')"
                        )
                elif clean_amount is None:
                    if transaction_type == "EXPIRATION":
                        clean_amount = Decimal('0')
                    else:
                        skip_reasons["no_amount"] += 1
                        logger.warning(f"Row {row_idx} skipped - no usable amount: '{amount_str}'")
                        continue

                # #72: recover a quantity/price spilled across the fixed
                # Quantity|Price column boundary; non-option equity only (option
                # contracts' 2-decimal display prices won't reconcile with the
                # x100 amount). Schwab sells carry a negative quantity, which
                # reconcile_equity_qty_price preserves.
                if (transaction_type in ("BUY", "SELL", "REINVESTMENT")
                        and security_type != SecurityType.OPTION
                        and clean_quantity and clean_price):
                    new_qty, new_price = reconcile_equity_qty_price(
                        clean_quantity, clean_price, clean_amount,
                        context=f"Row {row_idx}: {transaction_type} {symbol or 'N/A'} on {parsed_date}",
                    )
                    if (new_qty, new_price) != (clean_quantity, clean_price):
                        logger.warning(
                            f"Row {row_idx}: recovered misaligned quantity/price for "
                            f"{transaction_type} {symbol or 'N/A'} on {parsed_date}: "
                            f"{clean_quantity}/{clean_price} -> {new_qty}/{new_price}"
                        )
                        clean_quantity, clean_price = new_qty, new_price

                # Split fee into separate transaction if present on BUY/SELL
                if clean_fee > 0 and transaction_type in ("BUY", "SELL"):
                    # Security transaction: remove fee from net amount
                    security_amount = clean_amount + clean_fee
                    investment_transactions.append(
                        ParsedInvestmentTransaction(
                            transaction_date=parsed_date,
                            transaction_type=transaction_type,
                            symbol=symbol,
                            api_symbol=api_symbol,
                            description=description,
                            quantity=clean_quantity,
                            price_per_share=clean_price,
                            total_amount=security_amount,
                            security_type=security_type
                        )
                    )
                    # Fee transaction — include parent context for unique hashing
                    fee_desc = _build_fee_description_from_text(description, transaction_type, security_amount)
                    investment_transactions.append(
                        ParsedInvestmentTransaction(
                            transaction_date=parsed_date,
                            transaction_type="FEE",
                            symbol=symbol,
                            api_symbol=None,
                            description=fee_desc,
                            quantity=None,
                            price_per_share=None,
                            total_amount=-clean_fee,
                            security_type=None
                        )
                    )
                    logger.debug(f"Parsed (split): {parsed_date} | {transaction_type} | {symbol or 'N/A'} | security=${security_amount} | fee=${-clean_fee}")
                else:
                    investment_transactions.append(
                        ParsedInvestmentTransaction(
                            transaction_date=parsed_date,
                            transaction_type=transaction_type,
                            symbol=symbol,
                            api_symbol=api_symbol,
                            description=description,
                            quantity=clean_quantity,
                            price_per_share=clean_price,
                            total_amount=clean_amount,
                            security_type=security_type
                        )
                    )
                    logger.debug(f"Parsed: {parsed_date} | {transaction_type} | {symbol or 'N/A'} | ${clean_amount}")

            except (ValueError, InvalidOperation, IndexError) as e:
                skip_reasons["parse_error"] += 1
                logger.warning(f"Skipping row {row_idx} due to parsing error: {row} -> {e}")
                continue

        # Log skip statistics
        logger.info(f"Row processing summary: {len(all_rows)} total rows")
        logger.info(f"  Parsed: {len(investment_transactions)}")
        logger.info(f"  Skipped - Empty rows: {skip_reasons['empty']}")
        logger.info(f"  Skipped - Too few columns: {skip_reasons['too_few_cols']}")
        logger.info(f"  Skipped - No valid date: {skip_reasons['no_date']}")
        logger.info(f"  Skipped - Date parse failed: {skip_reasons['date_parse_fail']}")
        logger.info(f"  Skipped - No amount: {skip_reasons['no_amount']}")
        logger.info(f"  Skipped - Parse errors: {skip_reasons['parse_error']}")

        logger.info(f"Successfully parsed {len(investment_transactions)} investment transactions from Schwab statement")

    return ParsedData(account_info=account_info, investment_transactions=investment_transactions)

def parse_csv(file_source: Union[Path, IO[bytes]]) -> ParsedData:
    """
    Parses a Schwab CSV file (from online export).

    CSV Format:
    "Date","Action","Symbol","Description","Quantity","Price","Fees & Comm","Amount"
    "12/30/2024","Credit Interest","","SCHWAB1 INT 11/27-12/29","","","","$0.09"
    "06/17/2024","Sell to Close","JPM 08/16/2024 200.00 C","CALL J P MORGAN CHASE & $200 EXP 08/16/24","1","$4.60","$0.67","$459.33"
    """
    logger.info("Parsing investment transaction data from Schwab CSV...")
    investment_transactions: List[ParsedInvestmentTransaction] = []
    account_info: Optional[ParsedAccountInfo] = None

    import io

    # Handle both file path and in-memory stream
    if isinstance(file_source, io.BytesIO):
        text_stream = io.TextIOWrapper(file_source, encoding='utf-8')
        lines = text_stream.readlines()
    elif isinstance(file_source, Path):
        with open(file_source, 'r', encoding='utf-8') as f:
            lines = f.readlines()
    else:
        text_stream = io.TextIOWrapper(file_source, encoding='utf-8')
        lines = text_stream.readlines()

    # Parse CSV
    csv_reader = csv.reader(lines)
    header = next(csv_reader, None)

    if not header or 'Date' not in header[0]:
        logger.warning("Invalid Schwab CSV format - missing header row")
        return ParsedData(account_info=account_info, investment_transactions=investment_transactions)

    for row in csv_reader:
        if not row or len(row) < 8:
            continue

        try:
            # CSV columns: Date, Action, Symbol, Description, Quantity, Price, Fees & Comm, Amount
            date_str = row[0].strip().strip('"')
            action = row[1].strip().strip('"')
            symbol_raw = row[2].strip().strip('"')
            description = row[3].strip().strip('"')
            quantity_str = row[4].strip().strip('"')
            price_str = row[5].strip().strip('"')
            fees_str = row[6].strip().strip('"')
            amount_str = row[7].strip().strip('"')

            # Skip empty rows
            if not date_str or not action:
                continue

            # Parse date (format: MM/DD/YYYY)
            parsed_date = None
            try:
                parsed_date = datetime.strptime(date_str, "%m/%d/%Y").date()
            except ValueError:
                logger.warning(f"Could not parse date: {date_str}")
                continue

            if _is_stock_split(action):
                split_txn = _build_split_transaction(parsed_date, symbol_raw, description, quantity_str)
                if split_txn is None:
                    raise StatementParseError(
                        f"Schwab CSV: stock split on {parsed_date} missing ticker or share count "
                        f"(symbol='{symbol_raw}', quantity='{quantity_str}')"
                    )
                investment_transactions.append(split_txn)
                continue

            # Normalize transaction type (signed amount resolves interest charge
            # vs income — see _normalize_transaction_type).
            transaction_type = _normalize_transaction_type(action, clean_decimal(amount_str))

            # Extract symbol (underlying ticker only)
            symbol = _extract_symbol(symbol_raw, action) if symbol_raw else None

            # Parse numerical values (#71: shared cleaner + trade invariant)
            quantity = clean_decimal(quantity_str)
            price = clean_decimal(price_str)
            fee = clean_decimal(fees_str) or Decimal('0')
            amount = clean_decimal(amount_str)

            # #71: BUY/SELL/REINVESTMENT must carry quantity, price, AND amount —
            # else fail the statement rather than persist a corrupt holding. Cash
            # rows with no usable amount default to zero (interest/transfer
            # placeholders), as before.
            if transaction_type in ("BUY", "SELL", "REINVESTMENT"):
                missing = [
                    name for name, val in (
                        ("quantity", quantity),
                        ("price", price),
                        ("amount", amount),
                    ) if val is None
                ]
                if missing:
                    raise StatementParseError(
                        f"Schwab CSV: {transaction_type} {symbol or 'N/A'} missing "
                        f"required field(s): {', '.join(missing)} "
                        f"(quantity='{quantity_str}', price='{price_str}', amount='{amount_str}')"
                    )
            elif amount is None:
                amount = Decimal('0')

            # Determine security type (for BUY/SELL/EXPIRATION)
            security_type = None
            if transaction_type in ["BUY", "SELL", "EXPIRATION"]:
                # Check if it's an option based on the Symbol column format or description
                # Options in Symbol column: "JPM 08/16/2024 200.00 C" (contains date and strike)
                # Options in Description: starts with "CALL" or "PUT" and contains "EXP"
                desc_upper = description.upper()
                has_option_symbol = symbol_raw and (
                    re.search(r'\d{2}/\d{2}/\d{4}', symbol_raw) or  # Date pattern in symbol
                    re.search(r'\d+\.\d{2}\s+[CP]$', symbol_raw)     # Strike and C/P at end
                )
                has_option_desc = (desc_upper.startswith("CALL") or desc_upper.startswith("PUT")) and "EXP" in desc_upper

                if has_option_symbol or has_option_desc:
                    security_type = SecurityType.OPTION
                elif symbol:
                    security_type = classify_security_type(symbol)

            # Format API symbol
            api_symbol = _format_api_symbol(symbol, description, security_type) if symbol else None

            # Fallback: build OCC from structured symbol column (e.g. "AAPL 01/19/2024 180.00 C")
            if not api_symbol and security_type == SecurityType.OPTION and symbol_raw:
                sym_match = re.match(
                    r'([A-Z]{1,5})\s+(\d{2}/\d{2}/\d{4})\s+([\d.]+)\s+([CP])',
                    symbol_raw
                )
                if sym_match:
                    try:
                        expiry_date = datetime.strptime(sym_match.group(2), "%m/%d/%Y")
                        strike_int = int(float(sym_match.group(3)) * 1000)
                        api_symbol = f"{sym_match.group(1)}{expiry_date.strftime('%y%m%d')}{sym_match.group(4)}{strike_int:08d}"
                    except (ValueError, IndexError):
                        pass

            # Split fee into separate transaction if present on BUY/SELL
            if fee > 0 and transaction_type in ("BUY", "SELL"):
                security_amount = amount + fee
                investment_transactions.append(
                    ParsedInvestmentTransaction(
                        transaction_date=parsed_date,
                        transaction_type=transaction_type,
                        symbol=symbol,
                        description=description,
                        quantity=quantity,
                        price_per_share=price,
                        total_amount=security_amount,
                        security_type=security_type,
                        api_symbol=api_symbol
                    )
                )
                investment_transactions.append(
                    ParsedInvestmentTransaction(
                        transaction_date=parsed_date,
                        transaction_type="FEE",
                        symbol=symbol,
                        api_symbol=None,
                        description=f"Trading fees for {action} ({transaction_type} {security_amount})",
                        quantity=None,
                        price_per_share=None,
                        total_amount=-fee,
                        security_type=None
                    )
                )
            else:
                investment_transactions.append(
                    ParsedInvestmentTransaction(
                        transaction_date=parsed_date,
                        transaction_type=transaction_type,
                        symbol=symbol,
                        description=description,
                        quantity=quantity,
                        price_per_share=price,
                        total_amount=amount,
                        security_type=security_type,
                        api_symbol=api_symbol
                    )
                )
        except (ValueError, InvalidOperation, IndexError) as e:
            logger.warning(f"Skipping row in Schwab CSV due to parsing error: {row} -> {e}")
            continue

    logger.info(f"Successfully parsed {len(investment_transactions)} investment transactions from Schwab CSV")

    return ParsedData(account_info=account_info, investment_transactions=investment_transactions)

def parse(file_source: Union[Path, IO[bytes]], is_csv: bool = False) -> ParsedData:
    """
    Main entry point for parsing Schwab statements.
    Supports both PDF and CSV formats.
    """
    if is_csv:
        return parse_csv(file_source)
    return parse_statement(file_source)
