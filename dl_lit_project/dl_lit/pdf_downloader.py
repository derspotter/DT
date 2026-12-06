import os
import requests
import hashlib
import threading
from pathlib import Path
from .utils import ServiceRateLimiter, get_thread_session
from .download_path import discard_download, write_staged
try:
    import fitz  # PyMuPDF
    PYMUPDF_AVAILABLE = True
except ImportError:
    PYMUPDF_AVAILABLE = False

# PyMuPDF is not thread-safe, and the enrich pool validates downloads on several
# threads: every fitz call in this process runs under this one lock.
_FITZ_LOCK = threading.Lock()

# ANSI escape codes for colors
GREEN = '\033[92m'
RED = '\033[91m'
YELLOW = '\033[93m'
RESET = '\033[0m'

class PDFDownloader:
    """Manages the downloading of PDF files from various sources."""

    def __init__(self, download_dir: str | Path, rate_limiter: ServiceRateLimiter, mailto: str = "your.email@example.com"):
        """
        Initializes the downloader.
        Args:
            download_dir: The base directory where PDFs will be saved.
            rate_limiter: A configured ServiceRateLimiter instance.
            mailto: An email address for API politeness headers.
        """
        self.download_dir = Path(download_dir)
        self.download_dir.mkdir(parents=True, exist_ok=True)
        self.rate_limiter = rate_limiter
        self.headers = {
            'User-Agent': f'dl-lit/0.1 (mailto:{mailto})'
        }

    def _calculate_checksum(self, content: bytes) -> str:
        """Calculates the SHA256 checksum of the file content."""
        return hashlib.sha256(content).hexdigest()

    def validate_pdf(self, content: bytes, ref_type: str | None = None) -> bool:
        """Validate PDF bytes with PyMuPDF when available."""
        if not content:
            return False
        if not content.lstrip().startswith(b"%PDF-"):
            return False
        if not PYMUPDF_AVAILABLE:
            return True

        ref_type_val = (ref_type or "").lower()
        # Many valid article PDFs are only 1-4 pages; rejecting them creates
        # false "invalid PDF" failures on working mirrors.
        min_pages = 20 if ref_type_val == "book" else 1

        try:
            with _FITZ_LOCK, fitz.open(stream=content, filetype="pdf") as doc:
                if doc.is_encrypted:
                    return False
                if doc.page_count < min_pages:
                    return False
                return True
        except fitz.FileDataError as e:
            error_msg = str(e).lower()
            if "css syntax error" in error_msg:
                return True
            return False
        except Exception:
            return False

    @staticmethod
    def _classify_error(error_msg: str | None) -> str:
        text = (error_msg or "").lower()
        if "no pdf url provided" in text:
            return "no_pdf_url"
        if "403" in text or "forbidden" in text:
            return "forbidden"
        if "404" in text or "not found" in text:
            return "not_found"
        if "429" in text or "too many requests" in text or "rate limit" in text:
            return "rate_limited"
        if "timed out" in text or "timeout" in text:
            return "timeout"
        if "empty file" in text:
            return "empty_file"
        if "failed pdf validation" in text:
            return "invalid_pdf"
        if "request failed" in text:
            return "request_error"
        return "download_error"

    def _download_and_save(self, pdf_url: str, destination_filename: str, source: str, ref_type: str | None = None, part_suffix: str | None = None) -> tuple[Path | None, str | None, str | None, dict]:
        """
        Generic internal method to download a PDF from a URL and save it.

        With ``part_suffix`` the bytes go to a new staged file ``<name><part_suffix>``
        (exclusive create, see ``download_path.write_staged``), which the writer publishes.
        """
        if not pdf_url:
            error = f"No PDF URL provided by {source}."
            return None, None, error, {
                "source": source,
                "url": pdf_url,
                "outcome": "failure",
                "failure_category": self._classify_error(error),
                "detail": error,
            }

        try:
            print(f"[Downloader] Attempting to download from {source}: {pdf_url}")
            # Use a generic rate limit for downloads, as we don't know the host in advance
            self.rate_limiter.wait_if_needed('default') 
            response = get_thread_session("download").get(
                pdf_url, headers=self.headers, timeout=60, allow_redirects=True
            )
            response.raise_for_status()

            pdf_content = response.content
            if not pdf_content:
                 error = f"Downloaded empty file from {source}."
                 return None, None, error, {
                     "source": source,
                     "url": pdf_url,
                     "outcome": "failure",
                     "failure_category": self._classify_error(error),
                     "detail": error,
                 }

            if not self.validate_pdf(pdf_content, ref_type=ref_type):
                content_type = response.headers.get('Content-Type', '')
                error = f"Downloaded file from {source} failed PDF validation. Content-Type: {content_type}"
                return None, None, error, {
                    "source": source,
                    "url": pdf_url,
                    "outcome": "failure",
                    "failure_category": self._classify_error(error),
                    "detail": error,
                }

            checksum = self._calculate_checksum(pdf_content)
            
            safe_filename = "".join(c for c in destination_filename if c.isalnum() or c in ('.', '_', '-')).rstrip()
            destination_path = self.download_dir / safe_filename

            if part_suffix:
                try:
                    # Absolute but unresolved: a symlink at the final name must not move the
                    # stage (and so the published name) into another directory. Nothing
                    # fallible runs between creating the stage and handing its path back.
                    destination_path = Path(write_staged(os.path.abspath(destination_path), pdf_content, part_suffix))
                except FileExistsError as e:
                    error = f"Staged file name for {source} already taken: {e}"
                    return None, None, error, {
                        "source": source,
                        "url": pdf_url,
                        "outcome": "failure",
                        "failure_category": "stage_name_taken",
                        "detail": error,
                    }
            else:
                with open(destination_path, 'wb') as f:
                    f.write(pdf_content)
            
            if part_suffix:
                try:
                    print(f"{GREEN}[Downloader] Successfully downloaded from {source} and staged as: {destination_path}{RESET}")
                except BaseException:
                    discard_download(str(destination_path))
                    raise
                return destination_path, checksum, None, {
                    "source": source,
                    "url": pdf_url,
                    "outcome": "success",
                    "detail": str(destination_path),
                }
            print(f"{GREEN}[Downloader] Successfully downloaded from {source} and saved to: {destination_path}{RESET}")
            return destination_path.resolve(), checksum, None, {
                "source": source,
                "url": pdf_url,
                "outcome": "success",
                "detail": str(destination_path.resolve()),
            }

        except requests.exceptions.RequestException as e:
            error_msg = f"Request failed from {source}: {e}"
            print(f"{RED}[Downloader] {error_msg}{RESET}")
            return None, None, error_msg, {
                "source": source,
                "url": pdf_url,
                "outcome": "failure",
                "failure_category": self._classify_error(error_msg),
                "detail": error_msg,
            }

    def attempt_download(self, metadata: dict, ref_type: str | None = None, part_suffix: str | None = None) -> tuple[Path | None, str | None, str | None, list[dict]]:
        """
        Tries to download a PDF using various sources based on the provided metadata.
        The metadata should be the enriched data from OpenAlexScraper.
        
        Returns:
            A tuple of (path_to_file, checksum, source_of_download, attempts).
            Returns (None, None, None, attempts) if all attempts fail.
        """
        attempts: list[dict] = []
        doi = metadata.get('doi')
        if not doi:
             # Create a fallback filename if no DOI is present
            openalex_id = metadata.get('id', '').split('/')[-1]
            title_slug = metadata.get('display_name', 'untitled')[:20].replace(' ', '_')
            filename = f"{openalex_id or title_slug}.pdf"
        else:
            filename = f"{doi.replace('/', '_')}.pdf"

        # Strategy 1: Try Unpaywall's best OA location
        unpaywall_meta = metadata.get('unpaywall')
        if unpaywall_meta and unpaywall_meta.get('best_oa_location'):
            pdf_url = unpaywall_meta['best_oa_location'].get('url_for_pdf')
            if pdf_url:
                path, checksum, err, attempt = self._download_and_save(pdf_url, filename, "Unpaywall", ref_type=ref_type, part_suffix=part_suffix)
                attempts.append(attempt)
                if path:
                    return path, checksum, "Unpaywall", attempts
                else:
                    print(f"{YELLOW}[Downloader] Unpaywall download failed: {err}{RESET}")

        # Strategy 2: Try OpenAlex's open_access.oa_url
        oa_url = metadata.get('open_access', {}).get('oa_url')
        if oa_url:
            path, checksum, err, attempt = self._download_and_save(oa_url, filename, "OpenAlex OA URL", ref_type=ref_type, part_suffix=part_suffix)
            attempts.append(attempt)
            if path:
                return path, checksum, "OpenAlex OA URL", attempts
            else:
                print(f"{YELLOW}[Downloader] OpenAlex OA URL download failed: {err}{RESET}")

        # Strategy 3: Try OpenAlex primary_location's pdf_url
        pdf_url = metadata.get('primary_location', {}).get('pdf_url')
        if pdf_url:
            path, checksum, err, attempt = self._download_and_save(pdf_url, filename, "OpenAlex PDF URL", ref_type=ref_type, part_suffix=part_suffix)
            attempts.append(attempt)
            if path:
                return path, checksum, "OpenAlex PDF URL", attempts
            else:
                print(f"{YELLOW}[Downloader] OpenAlex PDF URL download failed: {err}{RESET}")

        print(f"{RED}[Downloader] All download attempts failed for DOI: {doi}{RESET}")
        return None, None, None, attempts
