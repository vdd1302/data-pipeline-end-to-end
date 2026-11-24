"""JavaScript snippets that TopCVCrawler runs inside the page.

All of them are read-only: no cookies, storage or input values leave the browser, and the
results are bounded structural diagnostics rather than page HTML.
"""

# Probe only the *verified* TopCV listing/empty selectors. Neither a URL
# change nor document.readyState=complete proves AJAX results have arrived.
# Return bounded structural diagnostics, never full HTML or input values.
LISTING_STATE_JS = r"""
const root = document.querySelector('.job-list-search-result');
const cards = root ? Array.from(root.querySelectorAll(':scope > .job-item-search-result')) : [];
const empty = document.querySelector('.none-suitable-job__content');
const visible = (el) => {
 if (!el) return false;
 const cs = getComputedStyle(el), r = el.getBoundingClientRect();
 return cs.display !== 'none' && cs.visibility !== 'hidden' && r.width > 0 && r.height > 0;
};
const containerPattern = /job-list|search-result|none-suitable|no-result|no-job|empty-result|loading|spinner|skeleton/i;
const selected = Array.from(document.querySelectorAll('#main [class], #main [id]'))
 .filter(el => visible(el) && containerPattern.test(String(el.className || '')+' '+(el.id || '')))
 .slice(0, 16).map(el => ({
    tag: el.tagName.toLowerCase(),
    class: String(el.className || '').slice(0, 110),
    id: String(el.id || '').slice(0, 80)
 }));
const main = document.querySelector('#main');
const topSections = main ? Array.from(main.children).slice(0, 14).map(el => ({
    tag: el.tagName.toLowerCase(),
    id: String(el.id || '').slice(0, 80),
    class: String(el.className || '').slice(0, 110),
    visible: visible(el)
})) : [];
const jobIds = cards.slice(0, 8).map(el => String(el.getAttribute('data-job-id') || '').slice(0, 24));
const emptyVisible = visible(empty);
const domReady = Boolean(cards.length || emptyVisible);
return {
  document_ready_state: document.readyState,
  listing_container_present: Boolean(root),
  listing_cards_count: cards.length,
  empty_marker_present: Boolean(empty),
  empty_marker_visible: emptyVisible,
  verified_structure_present: domReady,
  signature: (cards.length ? 'cards:'+cards.length+':'+jobIds.join(',') : (emptyVisible ? 'empty' : 'none')),
  sample_job_ids: jobIds,
  relevant_visible_containers: selected,
  main_top_sections: topSections
};
"""


# Navigation Timing records the main document's HTTP status (Chrome 109+).
DOCUMENT_HTTP_STATUS_JS = (
    "const entry = performance.getEntriesByType('navigation')[0];"
    "return entry && typeof entry.responseStatus === 'number' ? entry.responseStatus : null;"
)


# Read-only UI inventory. Never reads input values, cookies, localStorage, or
# HTML of profile/account panels. This is a DOM calibration aid, NOT verified
# selectors for automatic searching.
NAVIGATION_AUDIT_JS = r"""
// Read-only, mode-aware UI survey. No cookie/storage access and NO input values.
const limit = Math.max(20, Math.min(Number(arguments[0]) || 120, 240));
const stage = String(arguments[1] || 'entry');
const targetKeyword = String(arguments[2] || '');
const safe = (v,n=100)=>String(v||'')
  .replace(/[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/g,'[email]')
  .replace(/(?:\+84|0)(?:[ .-]?[0-9]){9,10}/g,'[phone]')
  .replace(/\s+/g,' ').trim().slice(0,n);
const visible=(el)=>{
 if(!el) return false;
 const r=el.getBoundingClientRect(), st=window.getComputedStyle(el);
 return st.visibility!=='hidden' && st.display!=='none' && r.width>0 && r.height>0;
};
const label = (selector)=>{
  const el=document.querySelector(selector);
  return visible(el) ? safe(el.innerText,90) : null;
};
const cssPath=(el)=>{
 const a=[];
 for(let i=0;el&&el.nodeType===1&&i<5;el=el.parentElement,i++){
   let s=el.tagName.toLowerCase();
   if(el.id && /^[a-zA-Z][\w:-]{0,70}$/.test(el.id)) { a.unshift(s+'#'+CSS.escape(el.id)); break; }
   const cl=Array.from(el.classList||[]).filter(c=>/^[a-zA-Z][\w-]{0,55}$/.test(c)).slice(0,2);
   if(cl.length) s+='.'+cl.map(c=>CSS.escape(c)).join('.');
   if(el.parentElement) {
      const siblings=Array.from(el.parentElement.children).filter(c=>c.tagName===el.tagName);
      if(siblings.length>1) s+=`:nth-of-type(${siblings.indexOf(el)+1})`;
   }
   a.unshift(s);
 }
 return a.join(' > ').slice(0,320);
};
const hint=/search|filter|category|ngành|nghề|vị trí|keyword|location|city|tỉnh|quận|huyện|phường|địa điểm|hà nội|hồ chí minh|công nghệ|chọn|xác nhận|tiếp|next|page|pagination|option|dropdown|popup|dialog|select|list|apply|áp dụng/i;
const selector = [
  '#frm-search-job *','#box-option-search-job *',
  '[role="dialog"] *','[role="listbox"] *','[role="option"]',
  '[aria-modal="true"] *',
  '[class*="category"]','[class*="Category"]','[class*="location"]',
  '[class*="Location"]','[class*="province"]','[class*="district"]',
  '[class*="dropdown"]','[class*="Dropdown"]','[class*="popup"]',
  '[class*="Popup"]','[class*="option"]','[class*="Option"]',
  '[class*="pagination"]','[class*="paging"]','[class*="city"]',
  'button','input','select','label','[role="combobox"]','[role="button"]',
  '[aria-expanded]','[aria-selected]'
].join(',');
const nodes=Array.from(document.querySelectorAll(selector));
const found=[];
for(const el of nodes) {
 if(!visible(el)) continue;
 const tag=el.tagName.toLowerCase();
 const role=el.getAttribute('role')||'';
 const attrs={};
 for(const k of ['id','name','type','role','placeholder','aria-label',
                  'aria-expanded','aria-selected','aria-controls','data-testid','title']) {
   if(el.hasAttribute(k)) attrs[k]=safe(el.getAttribute(k),90);
 }
 attrs.class=safe(typeof el.className==='string'?el.className:'',140);
 const text=safe(el.innerText||(tag==='label'?el.textContent:''),100);
 const parent=el.parentElement;
 const parent_class=safe(parent && typeof parent.className==='string' ? parent.className:'',100);
 const ctx=[text,...Object.values(attrs),parent_class].join(' ');
 const isInput=['input','select','button'].includes(tag)||['option','combobox','button'].includes(role);
 if(!hint.test(ctx) && !isInput) continue;
 const withinForm=Boolean(el.closest('#frm-search-job'));
 const isCategory=/category|ngành|nghề|công nghệ thông tin/i.test(ctx);
 const isLocation=/location|province|city|tỉnh|quận|huyện|phường|địa điểm|hà nội/i.test(ctx);
 const isPaging=/pagination|paging|next|trang sau|trang tiếp|page-number/i.test(ctx);
 const inOverlay=Boolean(el.closest('[role="dialog"],[role="listbox"],[aria-modal="true"],'+
   '[class*="dropdown"],[class*="popup"],[class*="Popup"]'));
 // Favor scoped form controls and transient picker options rather than 1000+ cards.
 let score=(withinForm?100:0)+(inOverlay?125:0)+(isInput?30:0);
 if(stage==='sector_picker_open') score+=isCategory?240:0;
 if(stage==='location_picker_open') score+=isLocation?240:0;
 if(stage==='search_results') score+=isPaging?200:0;
 if(stage==='entry') score+=withinForm?140:0;
 if(role==='option'||tag==='label') score+=50;
 if(el.id==='keyword') score+=350;
 if(el.id==='category-filter-desktop-container-box-search-page-job'||
    el.id==='location-selection-desktop-job-listing-box-search-job') score+=350;
 if(!withinForm && !inOverlay && /job-item-search-result|job-list-search-result|box-job-list/.test(cssPath(el))) score-=350;
 found.push({score, data:{tag,css_path:cssPath(el),text,attributes:attrs,parent_class}});
}
found.sort((a,b)=>b.score-a.score);
const kw=document.querySelector('#frm-search-job #keyword');
const selectedCategory=label('#category-filter-desktop-container-box-search-page-job .select-category');
const selectedLocation=label('#location-selection-desktop-job-listing-box-search-job .select-multi-location');
return {
 page_url: location.origin + location.pathname,
 query_parameter_keys: Array.from(new URLSearchParams(location.search).keys()).slice(0,16),
 page_title: safe(document.title,130),
 total_visible_relevant_controls: found.length,
 truncated: found.length > limit,
 controls: found.slice(0,limit).map(x=>x.data),
 observed_state: {
   search_form_present: Boolean(document.querySelector('#frm-search-job')),
   keyword_control_present: Boolean(kw),
   keyword_matches_target: kw ? String(kw.value||'').trim().toLocaleLowerCase() === targetKeyword.trim().toLocaleLowerCase() : false,
   category_label: selectedCategory,
   location_label: selectedLocation,
   heading: label('#search-job-heading'),
   listing_cards_in_dom: document.querySelectorAll('.job-list-search-result > .job-item-search-result').length,
   visible_dialog_count: Array.from(document.querySelectorAll('[role="dialog"],[aria-modal="true"]')).filter(visible).length,
   location_notice_open: Boolean(document.querySelector('#location-selection__notice-new-location.open'))
 }
};
"""
