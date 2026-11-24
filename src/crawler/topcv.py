"""TopCV browser transport: opens verified public URLs and captures listing/detail pages.

Every page is checked for denial, challenge and rate limiting before it is accepted, and
each capture carries the HTTP evidence the pipeline needs. Nothing here guesses a search
scope: it only follows verified results URLs, observed pagination links and the verified
keyword form.

No crawl-run orchestration, scheduling, or SQL writes live here.
"""
from __future__ import annotations

import hashlib
from datetime import datetime, timezone
import os
from pathlib import Path
import sys
import time
from urllib.parse import urlsplit

from selenium import webdriver
from selenium.common.exceptions import TimeoutException, WebDriverException
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC

from . import selectors as S
from .captures import DetailCapture, ListingCapture
from .config import CrawlerConfig
from .dom_probes import DOCUMENT_HTTP_STATUS_JS, LISTING_STATE_JS, NAVIGATION_AUDIT_JS
from .parser import (
    AccessChallenge, LayoutChanged, check_challenge, normalize_job_link,
    parse_detail_page, parse_listing_page,
)


class NavigationError(RuntimeError):
    """A page cannot be reliably navigated/verified; do not save it as success."""


# Any one of these roots proves a job detail page (standard, quick or brand layout) has rendered.
_DETAIL_ROOTS = (S.STANDARD_ROOT, S.QUICK_ROOT, S.BRAND_ROOT)


class TopCVCrawler:
    def __init__(self, cfg: CrawlerConfig, artifacts_dir: str | Path = 'artifacts', *, observe_http=False):
        if not isinstance(cfg, CrawlerConfig):
            raise TypeError('TopCVCrawler expects load_runtime_config(), not a dict.')
        self.cfg = cfg
        self.driver = None
        self.artifacts = Path(artifacts_dir)
        if not self.artifacts.is_absolute():
            self.artifacts = cfg.config_path.parent.parent / self.artifacts
        self.wait_seconds = cfg.selenium.explicit_wait_seconds
        self.observe_http = observe_http
        self.last_response_evidence = {}
        self._last_http_error = None
        self._http_checked = False
        self._on_wait_tick = None
        # Set only by the opt-in undetected transport (src/crawler/undetected.py).
        self._uc = None

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, *_):
        self.close()

    def start(self):
        if self.driver is not None:
            raise RuntimeError('Chrome is already started.')
        if self.cfg.selenium.browser != 'chrome':
            raise ValueError('This Selenium transport supports Chrome only.')
        if self.cfg.selenium.driver == 'undetected':
            from .undetected import UndetectedSession
            self._uc = UndetectedSession.start(
                self.cfg.selenium, in_container=os.environ.get('TOPCV_CONTAINER_BROWSER') == '1')
            self.driver = self._uc.driver
            return self
        options = self.cfg.selenium.build_chrome_options()
        if self.observe_http:
            options.set_capability('goog:loggingPrefs', {'performance': 'ALL'})
        # Chrome creates its own profile folder; no profile is shipped with ZIP.
        driver_path = os.environ.get('CHROMEDRIVER_PATH') or None
        if driver_path:
            from selenium.webdriver.chrome.service import Service
            self.driver = webdriver.Chrome(service=Service(executable_path=driver_path), options=options)
        else:
            self.driver = webdriver.Chrome(options=options)
        try:
            self.driver.set_page_load_timeout(self.cfg.selenium.page_load_timeout_seconds)
            return self
        except Exception:
            self.close()
            raise

    def close(self):
        driver, self.driver = self.driver, None
        self._uc = None
        if driver is not None:
            driver.quit()

    def _driver(self):
        if self.driver is None:
            raise RuntimeError('Browser not started. Use TopCVCrawler(...).start().')
        return self.driver

    def _reset_access_state(self) -> None:
        """Forget the HTTP evidence of the previous page before judging a new one."""
        self.last_response_evidence = {}
        self._last_http_error = None
        self._http_checked = False

    def _goto(self, url: str) -> None:
        """Navigate the current tab; the undetected transport loads the page detached."""
        if self._uc is None:
            self._driver().get(url)
        else:
            self._uc.navigate(url, self._on_wait_tick)

    def _verification_sleep(self, seconds: float, remaining: float) -> None:
        if self._uc is None:
            time.sleep(seconds)
            return
        # A person is completing the check: leave Chrome with no driver attached
        # and only attach briefly, a few times a minute, to see whether it is done.
        self._uc.idle(min(max(seconds, 8.0), remaining))

    def _wait_out_challenge(self, exc: AccessChallenge) -> bool:
        """Give the browser's own non-interactive check time to finish by itself.

        Nothing is clicked or solved. A hard denial or rate limit never waits.
        """
        session = self._uc
        if session is None or exc.kind != 'challenge' or session.challenge_grace_seconds <= 0:
            return False
        deadline = time.monotonic() + session.challenge_grace_seconds
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            session.idle(min(5.0, max(0.5, remaining)), self._on_wait_tick)
            try:
                check_challenge(self._driver().page_source, self.cfg.anti_bot)
            except AccessChallenge as current:
                if current.kind != 'challenge':
                    return False
                continue
            self._reset_access_state()
            return True

    def snapshot(self, label='inspect') -> tuple[str, str]:
        """Write local HTML/screenshot on explicit request; may contain account data."""
        driver = self._driver()
        safe = ''.join(c if c.isalnum() or c in '-_' else '_' for c in label)[:100]
        self.artifacts.mkdir(parents=True, exist_ok=True)
        html_path = self.artifacts / f'{safe}.html'
        png_path = self.artifacts / f'{safe}.png'
        html_path.write_text(driver.page_source, encoding='utf-8')
        driver.save_screenshot(str(png_path))
        return str(html_path), str(png_path)

    def _manual_verification_enabled(self) -> bool:
        return (
            not self.cfg.selenium.headless
            and self.cfg.selenium.on_challenge == 'pause_for_manual_verification'
            and os.environ.get('TOPCV_CONTAINER_BROWSER') != '1'
        )

    def _pause_for_manual_verification(self, exc: AccessChallenge, *, ready=None) -> None:
        """Wait passively while a human completes verification in the visible Chrome UI."""
        timeout = float(self.cfg.selenium.manual_verification_timeout_seconds or 150)
        poll = max(0.5, float(self.cfg.selenium.verification_poll_interval_seconds or 2))
        deadline = time.monotonic() + timeout
        driver = self._driver()
        # \a rings the terminal bell so the operator notices without watching the screen.
        print(
            f'\a[TopCV] Cloudflare challenge detected ({driver.current_url}). '
            f'Please complete verification manually in the Chrome window within {int(timeout)}s. '
            'Do nothing else in that tab; the crawl resumes by itself afterwards.',
            file=sys.stderr,
            flush=True,
        )
        next_notice = time.monotonic() + 30
        while time.monotonic() < deadline:
            if callable(self._on_wait_tick):
                self._on_wait_tick()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            if time.monotonic() >= next_notice:
                print(f'[TopCV] Still waiting for manual verification: {int(remaining)}s left.',
                      file=sys.stderr, flush=True)
                next_notice += 30
            self._verification_sleep(min(poll, remaining), remaining)
            try:
                check_challenge(driver.page_source, self.cfg.anti_bot)
            except AccessChallenge:
                continue
            except WebDriverException:
                break
            if self.observe_http:
                self._last_http_error = None
                self._http_checked = False
                try:
                    self._check_http_access()
                    self._http_checked = bool(self.last_response_evidence)
                except AccessChallenge:
                    pass
            if ready is None or not self.cfg.selenium.require_target_page_after_verification or ready():
                print('[TopCV] Verification accepted; continuing the crawl.', file=sys.stderr, flush=True)
                self._last_http_error = None
                self._http_checked = False
                self.last_response_evidence = {'http_status': 200, 'response_class': 'HOST_AVAILABLE'}
                return
        print(f'[TopCV] No verification within {int(timeout)}s; stopping and holding the source '
              'for operator review.', file=sys.stderr, flush=True)
        exc.reason_code = 'manual_verification_timeout'
        raise exc

    def _check_access(self, *, ready=None, reuse_http=False) -> None:
        """Stop immediately on automated/hard denials; wait passively only in explicit manual UI mode."""
        driver = self._driver()
        http_error = None
        if self.observe_http:
            try:
                if reuse_http and self._http_checked:
                    http_error = self._last_http_error
                else:
                    self._last_http_error = None
                    self._http_checked = False
                    self._check_http_access()
                    self._http_checked = bool(self.last_response_evidence)
            except AccessChallenge as exc:
                self._http_checked = True
                http_error = exc
                self._last_http_error = exc
        try:
            check_challenge(driver.page_source, self.cfg.anti_bot)
            if http_error is not None:
                raise http_error
        except AccessChallenge as exc:
            if http_error is not None and http_error.kind == 'rate_limited':
                exc = http_error
            elif http_error is not None and exc.kind == 'challenge':
                exc.retry_after = http_error.retry_after
                if hasattr(http_error, 'http_status'):
                    exc.http_status = http_error.http_status
            evidence = dict(self.last_response_evidence)
            evidence.update(getattr(exc, 'safe_response', {}) or {})
            evidence['response_class'] = ('HOST_RATE_LIMIT' if exc.kind == 'rate_limited'
                                          else 'HOST_ACCESS_DENIED')
            evidence['reason_code'] = getattr(exc, 'reason_code', exc.kind)
            try:
                html = driver.page_source
                if isinstance(html, str):
                    evidence['body_sha256'] = hashlib.sha256(html.encode('utf-8')).hexdigest()
            except WebDriverException:
                pass
            exc.safe_response = evidence
            if 'http_status' in evidence:
                exc.http_status = evidence['http_status']
            if self._wait_out_challenge(exc):
                return
            if exc.kind in ('challenge', 'access_denied') and self._manual_verification_enabled():
                self._pause_for_manual_verification(exc, ready=ready)
                return
            raise exc

    @staticmethod
    def _unusable_status_error(status: int) -> NavigationError:
        """404/410 concern one job; 5xx is transient. Neither is usable page content."""
        job_local = status in (404, 410)
        exc = NavigationError('The public source URL did not return usable content')
        exc.http_status = int(status)
        exc.reason_code = 'source_url_unavailable' if job_local else 'transient_http_error'
        exc.safe_response = {'http_status': int(status),
                             'response_class': 'JOB_LOCAL' if job_local else 'TRANSIENT'}
        return exc

    def _judge_document_status(self, status, headers) -> None:
        """Keep the main document's status as evidence; raise for denials and unusable pages."""
        from src.market_pipeline.http_policy import access_error
        self.last_response_evidence = {}
        valid = type(status) in (int, float) and 100 <= status <= 599
        if valid:
            self.last_response_evidence['http_status'] = int(status)
        error = access_error(status, headers)
        if error:
            self.last_response_evidence.update(getattr(error, 'safe_response', {}))
            raise error
        if valid and (status in (404, 410) or status >= 500):
            raise self._unusable_status_error(status)

    def _check_http_access(self):
        """Use main-document signals, retaining only bounded public diagnostics."""
        import json
        driver = self._driver()
        if self._uc is not None:
            return self._check_http_access_from_page()
        try:
            entries = driver.get_log('performance')
        except (AttributeError, WebDriverException):
            return
        for entry in entries:
            try:
                message = json.loads(entry['message'])['message']
                params = message.get('params', {})
                response = params.get('response', {})
                if (message.get('method') == 'Network.responseReceived'
                        and params.get('type') == 'Document'
                        and response.get('url') == driver.current_url):
                    self._judge_document_status(response.get('status'), response.get('headers', {}))
            except (KeyError, TypeError, json.JSONDecodeError):
                continue

    def _check_http_access_from_page(self):
        """HTTP status of the current document, as Chrome itself recorded it.

        The undetected transport attaches after the page has loaded, so the
        DevTools network log has no entry for the navigation. Response headers
        are not available this way; challenge and denial pages are still told
        apart by their HTML markers in _check_access().
        """
        try:
            status = self._driver().execute_script(DOCUMENT_HTTP_STATUS_JS)
        except WebDriverException:
            return
        if type(status) is not int or not 100 <= status <= 599:
            return  # 0/None: Chrome has no status for this document
        self._judge_document_status(status, {})

    def _navigate(self, url: str) -> str:
        """Load a URL with fresh access evidence, stop on any denial, return the final URL."""
        driver = self._driver()
        self._reset_access_state()
        self._goto(url)
        self._check_access()
        return driver.current_url

    def open_public_listing(self, url: str) -> str:
        """Open a supplied, independently verified TopCV results URL.

        This is a single-URL diagnostic, NOT a generated-link search strategy.
        A redirect or changed page scope is checked by the diagnostic caller.
        """
        from .pipeline.discovery import route_query_allowed
        parsed = urlsplit(url)
        if (parsed.scheme != 'https' or parsed.hostname != 'www.topcv.vn'
                or parsed.port not in (None, 443) or parsed.username is not None
                or parsed.password is not None
                or (parsed.query and not route_query_allowed(parsed.query)) or parsed.fragment
                or not parsed.path.startswith('/tim-viec-lam-')):
            raise NavigationError('Only a public TopCV results URL is permitted in this diagnostic.')
        return self._navigate(url)

    def open_observed_result_page(self, url: str, route: str, *, page: int) -> str:
        """Follow only a validated href previously extracted from a page's DOM.

        Unlike M1h's exact first-page diagnostic, page >= 2 may contain a
        genuine page=N parameter. No pagination URL is ever constructed here.
        """
        from .pipeline.discovery import validate_page_url
        if page < 2 or not validate_page_url(url, route, page=page):
            raise NavigationError('Unverified TopCV pagination link; navigation refused.')
        final_url = self._navigate(url)
        if not validate_page_url(final_url, route, page=page):
            raise NavigationError('TopCV changed pagination URL/scope after navigation.')
        return final_url

    def inspect_navigation_controls(self, *, limit: int = 180, stage: str = 'entry', keyword: str = '') -> dict:
        """Read-only, bounded control inventory for calibrating TopCV live UI.

        No input values, cookies, browser storage, full HTML or screenshots
        are included. Selector paths are observations, not stable contracts.
        """
        self._check_access()
        result = self._driver().execute_script(NAVIGATION_AUDIT_JS, limit, stage, keyword)
        if not isinstance(result, dict) or not isinstance(result.get('controls'), list):
            raise NavigationError('TopCV UI inventory did not return expected data.')
        return result

    def _click_verified_control(self, selector: str, label: str) -> None:
        """Click only user-observed TopCV form controls, not unknown popup options."""
        driver = self._driver()
        self._check_access()
        try:
            element = WebDriverWait(driver, self.wait_seconds).until(
                EC.element_to_be_clickable((By.CSS_SELECTOR, selector))
            )
            element.click()
        except (TimeoutException, WebDriverException) as exc:
            raise NavigationError(f'Could not click {label} in the observed TopCV search form.') from exc

    def fill_verified_keyword(self, keyword: str) -> None:
        """Type only the intended keyword; retain the original browser event flow."""
        if not keyword or not keyword.strip():
            raise ValueError('Keyword must be nonempty.')
        driver = self._driver()
        self._check_access()
        try:
            element = WebDriverWait(driver, self.wait_seconds).until(
                EC.element_to_be_clickable((By.CSS_SELECTOR, S.KEYWORD_INPUT))
            )
            element.clear()
            element.send_keys(keyword)
            if element.get_attribute('value').strip().casefold() != keyword.strip().casefold():
                raise NavigationError('Keyword input did not retain the configured keyword.')
        except (TimeoutException, WebDriverException) as exc:
            raise NavigationError('Cannot fill the verified TopCV keyword input.') from exc

    def submit_verified_search_form(self) -> None:
        """Submit after caller confirms keyword/city/sector evidence, never blindly."""
        self._click_verified_control(S.SEARCH_BUTTON, 'search submit button')

    def inspect_listing_state(self) -> dict:
        """Return a bounded read-only signal of verified results vs unknown DOM.

        The search form, a finished document and a URL are NOT listing evidence.
        Never treat absence of result cards alone as a legitimate zero-job page.
        """
        driver = self._driver()
        probe = driver.execute_script(LISTING_STATE_JS)
        if not isinstance(probe, dict) or 'verified_structure_present' not in probe:
            raise NavigationError('Could not read the TopCV listing DOM status.')
        return {**probe, 'page_url': driver.current_url}

    def wait_for_listing_ready(self, *, baseline: dict | None = None, timeout_seconds: float | None = None) -> dict:
        """Wait until a verified listing DOM remains stable across three polls.

        Chrome uses page_load_strategy='eager': a legitimate TopCV listing can
        remain at document.readyState='interactive' while already displaying
        cards. Requiring 'complete' was incorrectly rejecting such listings.

        Structural readiness is still NOT proof of search scope or complete
        coverage: callers independently verify URL, title, city and card IDs.
        On same-URL AJAX searches, unchanged baseline results never qualify.
        """
        driver = self._driver()
        self._check_access()
        old = baseline or {}
        timeout = self.wait_seconds if timeout_seconds is None else float(timeout_seconds)
        last: dict = {}
        last_identity: tuple[str, str] | None = None
        stable_polls = 0

        def ready(_driver):
            nonlocal last, last_identity, stable_polls
            last = self.inspect_listing_state()
            state = last.get('document_ready_state')
            verified = last.get('verified_structure_present') is True
            signature = last.get('signature')
            page_url = last.get('page_url')

            # 'loading' is never sufficient. A visible container alone or a
            # ready document without validated cards/empty marker is not enough.
            if (state not in ('interactive', 'complete') or not verified
                    or not isinstance(page_url, str) or not page_url
                    or not isinstance(signature, str) or signature == 'none'):
                last_identity, stable_polls = None, 0
                return False

            # Preserve original stale-result gate for same-URL AJAX searches.
            if (old.get('verified_structure_present')
                    and page_url == old.get('page_url')
                    and signature == old.get('signature')):
                last_identity, stable_polls = None, 0
                return False

            identity = (page_url, signature)
            if identity == last_identity:
                stable_polls += 1
            else:
                last_identity, stable_polls = identity, 1

            # At 0.7-second poll frequency this requires ~1.4 s of evidence,
            # mitigating transient cards from a page still receiving AJAX.
            if stable_polls < 3:
                return False
            return last

        try:
            verified = WebDriverWait(driver, timeout, poll_frequency=0.7).until(ready)
        except TimeoutException:
            self._check_access()  # Never turn a denial/unknown DOM into success.
            return {'ready': False, 'reason': 'unverified_results_after_submit',
                    'last_observation': last or self.inspect_listing_state()}
        self._check_access()
        return {'ready': True, 'reason': 'verified_listing_structure',
                'last_observation': verified}

    def fetch_page_capture(self) -> ListingCapture:
        driver = self._driver()
        self._check_access()
        html, url = driver.page_source, driver.current_url
        captured_at = datetime.now(timezone.utc)
        rejected = []
        items = parse_listing_page(html, url, anti_bot=self.cfg.anti_bot,
                                   allow_partial=True, rejected_cards=rejected)
        return ListingCapture(url, html, items, captured_at, tuple(rejected),
                              self.last_response_evidence.get('http_status'))

    def fetch_detail_capture(self, job_url: str) -> DetailCapture:
        driver = self._driver()
        identity = normalize_job_link(job_url, 'https://www.topcv.vn')
        if identity is None:
            raise ValueError('Only validated public TopCV job detail URLs are allowed.')
        if self._uc is not None:
            # Undetected transport: one tab, loaded with no driver attached.
            self._goto(job_url)
            return self._read_detail(driver, identity)
        parent = driver.current_window_handle
        opened_via_js = False
        if hasattr(driver, 'execute_script') and isinstance(getattr(driver, 'window_handles', None), (list, tuple)):
            try:
                initial_handles = set(driver.window_handles)
                driver.execute_script("window.open(arguments[0], '_blank');", job_url)
                new_handles = [h for h in driver.window_handles if h not in initial_handles]
                if new_handles:
                    driver.switch_to.window(new_handles[-1])
                    opened_via_js = True
            except Exception:
                opened_via_js = False
        if not opened_via_js:
            driver.switch_to.new_window('tab')
            driver.get(job_url)
        try:
            return self._read_detail(driver, identity)
        finally:
            # Always restore listing tab; if opening tab failed don't close parent.
            if driver.current_window_handle != parent:
                driver.close()
                driver.switch_to.window(parent)

    def _read_detail(self, driver, identity) -> DetailCapture:
        """Verify access and layout of the detail page in the current tab, then parse it."""
        self._reset_access_state()
        def layout_present():
            return any(driver.find_elements(By.CSS_SELECTOR, css) for css in _DETAIL_ROOTS)

        def page_ready(_driver):
            check_challenge(driver.page_source, self.cfg.anti_bot)
            return layout_present()

        self._check_access(ready=lambda: page_ready(driver))

        try:
            WebDriverWait(driver, self.wait_seconds).until(page_ready)
        except AccessChallenge:
            self._check_access(reuse_http=True, ready=layout_present)
        except TimeoutException as exc:
            self._check_access(reuse_http=True, ready=layout_present)
            raise NavigationError('Timed out waiting for a verified TopCV detail layout.') from exc

        # A familiar DOM is not permission to parse a denied/rate-limited
        # response. Inspect the main-document HTTP status on this path too.
        self._check_access(reuse_http=True)
        html, actual_url = driver.page_source, driver.current_url
        captured_at = datetime.now(timezone.utc)
        parsed = parse_detail_page(html, actual_url, anti_bot=self.cfg.anti_bot,
                                   allow_partial=self.cfg.crawl.get('allow_partial_detail', True))
        actual = normalize_job_link(actual_url, 'https://www.topcv.vn')
        if actual is None or actual[1] != identity[1] or parsed['source_job_id'] != identity[1]:
            raise LayoutChanged('Detail redirected or job ID differs from the requested job.')
        return DetailCapture(actual[0], html, parsed, captured_at,
                             self.last_response_evidence.get('http_status'))
