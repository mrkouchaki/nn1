"""E911 findings | Five-section offline presentation
Python 3.10+ • Start from the supplied historical findings, or calculate the deck from your local exports.

Historical presentation, standard library only
    python e911_findings_brief.py --snapshot
    python e911_findings_brief.py --snapshot --v32-html results/e911_research_v32_20261228_141623_820791.html

Presentation from local data
    python -m pip install "duckdb>=1.4.3,<2"
    python e911_findings_brief.py --data-dir data --output-dir results --oracle off
    python e911_findings_brief.py --data-dir data --cache results/brief_counts.json
    python e911_findings_brief.py --from-cache results/brief_counts.json --output-dir results
    python e911_findings_brief.py --self-test

A default run reads e911_lte_master_gmlc_v2.csv and e911_lte_master_ims_v2.csv
from data/ beside this script. Missing masters stop the calculation. Use --snapshot
explicitly for historical evidence. Add --v32-html to import the matching daily
MME series into a snapshot. Fresh local runs compute those series directly.
The optional cache stores only aggregates. Keep the HTML and cache restricted.

Open the output HTML in a browser. Select Present for full screen, left/right arrows
to navigate, N for notes, Home to restart, and End for the trace plan.
State maps are embedded. For local boundary files, install pyogrio, pyproj and
shapely, then pass --psap-file psap/Final_Join.tab with its companion files.
Optional field overrides include --psap-id-field NENA_ID and --psap-name-field NAME.
The offline report uses no map tiles, remotely hosted fonts or external scripts.

Read-only Oracle enrichment is optional. Install python-dotenv and oracledb first.
    python e911_findings_brief.py --data-dir data --oracle required --env-file .env
"""
from __future__ import annotations
import argparse
import csv
from datetime import date, datetime
from html import escape
from math import sqrt
from pathlib import Path
import tempfile

import json, math, sys
try:
    import duckdb
except ImportError:
    duckdb=None
# ---------- Edit here or use --help ----------
DATA_DIR = Path(__file__).resolve().parent / "data"
GMLC = "e911_lte_master_gmlc_v2.csv"
IMS = "e911_lte_master_ims_v2.csv"
START, SPLIT, STOP = "2026-11-11", "2026-12-11", "2026-12-21"  # UTC, stop exclusive
MEMORY, THREADS = "5GB", 3
IMS_TIME_COLUMN = "auto"  # Without a verified clock, leave IMS outcomes unlinked.
IMS_SHIFT_SECONDS = 0     # Only change after verifying the source clock.
MAX_SKEW = 300
BAD_PSAP = {"0", "-1", "UNKNOWN", "NULL", "N/A", "NA", "NONE"}  # Align with source rules.
G_COLUMNS = dict(cid="UNIQ911_CID", t="CALL_BEGIN_TIME_UTC", dur="CALL_DURATION_SEC",
                 p="P2_SUCCESS", cell="SETUP_ECGI_DEC", ps="PSAP_ID", dev="IMEI",
                 complete="COMPLETE_CALL", exc="EXCEPTION_FLAG", test="TEST_CALL",
                 sim="PSAP_SIM_CALL", access="UMTS_PRESENCE")
I_COLUMNS = dict(cid="UNIQ911_CID", outcome="CLASSIFICATION", idev="MO_IMEI")
# Optional fields apply only when present. Verify units and category meanings before use.
# Supply actual column names, never data values. Absent optional fields are shown in the report.
G_EXTRA = dict(fallback="ROUTE_FALLBACK", default_flag="DEFAULT_ROUTED_CALL",
   lbr_try="LBR_ATTEMPTED", lbr_ok="LBR_SUCCESS", ps_diff="LBR_PSAP_DIFF",
   esrk_diff="ESRK_MISMATCH", site_id="USID", sip_sec="SIP_DELAY_SEC")
I_EXTRA = dict(p_leg="ORIG_PCSCF_1",e_leg="ORIG_E_CSCF_1",s_leg="TERM_E911_SBC_1",
   header_id="P_CSCF_HEADERINFO",route_id="ROUTE_ESINET",signature_id="SIGNATURE",
   provider_id="ESINET_PROVIDER",service_id="SERVICE",term_id="TERM_LEG",
   legs_id="CDRS_LEGS",session_id="SESSIONID",ims_cell="ECGI_DEC")
# December study uses these GMLC fields directly. The first result always comes from
# PL_RESULT_CODE. ALLOCATES_RESULT_CODE is optional and only used for later-index checks.
MME_FIELDS = dict(node_raw="MME_NAME",pool_raw="MME_POOL_NAME",psl_raw="PL_RESULT_CODE",
          sent_raw="PSL_FIRST_SENT_TIME",response_raw="PSL_FIRST_RESPONSE_TIME",
          lsr_raw="USED_IN_LSR",locate_raw="P2_LOCATE",alloc_raw="ALLOCATES_RESULT_CODE")
FOCUS = ("M-NC-N","M-NC-E")
BASE_FROM, BASE_UNTIL = "2026-11-11","2026-12-14"  # Tue\u2013Fri only, end exclusive
INC_FROM, INC_UNTIL, FOLLOW_UNTIL = "2026-12-15","2026-12-19","2026-12-21"
G_EXTRA.update(MME_FIELDS)
G_EXTRA.update(geo_market='MARKET',geo_state='STATE')

MIN_DEVICES = 3
# --------------------------------------------

def quote(x):
    return "'" + str(x).replace("'", "''") + "'"

def ident(x):
    return '"' + str(x).replace('"', '""') + '"'

def read_source(db, path, cols, is_ims=False, time_col="auto"):
    source = ("read_csv(" + quote(path.as_posix()) +
              ",header=true,all_varchar=true,delim=',',sample_size=20000,ignore_errors=false)")
    columns = {r[0].strip().upper():r[0] for r in db.execute("DESCRIBE SELECT * FROM "+source).fetchall()}
    mapping = dict(cols)
    if is_ims:
        if time_col.lower() == "auto":
            time_col = "STARTTIMEHUMAN" if "STARTTIMEHUMAN" in columns else ""
        if time_col:
            mapping["it"] = time_col
    fields = []
    for key, name in mapping.items():
        if name.upper() not in columns:
            raise ValueError(f"{path.name} lacks {name}. Check the mappings at the top.")
        fields.append(f"nullif(trim({ident(columns[name.upper()])}), '') as {ident(key)}")
    extras = I_EXTRA if is_ims else G_EXTRA
    for key,name in extras.items():
        present = columns.get((name or "").upper())
        expr = f"nullif(trim({ident(present)}), '')" if present else "NULL::VARCHAR"
        fields.append(f"{expr} AS {ident(key)}")
        db.execute("INSERT INTO fields VALUES (?,?,?,?)",[
            "IMS" if is_ims else "GMLC",key,name or "Disabled",present is not None])
    if is_ims and not time_col:
        fields.append("NULL::VARCHAR as it")
    db.execute("CREATE VIEW "+("ir" if is_ims else "gr")+" AS SELECT "+
               ",".join(fields)+" FROM "+source)
    return time_col

def stage(db, folder, start, split, stop, time_col, shift, runtime31=None):
    start, split, stop = map(date.fromisoformat, (start, split, stop))
    if not start < split < stop:
        raise ValueError("Expected start < split < stop, all UTC dates.")
    clock=read_masters(db,folder,time_col)
    empty_refs31(db)
    if runtime31 is not None:
        sources31(db,folder,*runtime31)
    # Same expressions as the full run, limited to a small sample for format diagnosis.
    db.execute("CREATE TEMP TABLE input_diagnostics(page varchar)")
    db.execute("INSERT INTO input_diagnostics VALUES (?)",[format_profile(db)])
    q = db.execute
    q("SET TimeZone='UTC'")
    q(r"""CREATE MACRO stamp(v) AS
       coalesce(try_cast(v as timestamptz)::timestamp,
          try_strptime(regexp_replace(regexp_replace(v,' UTC$',''),'([.][0-9]{6})[0-9]+','\1'),
          ['%d-%b-%y %I.%M.%S.%f %p','%d-%b-%y %I.%M.%S %p',
           '%d-%b-%Y %I.%M.%S.%f %p','%d-%b-%Y %I.%M.%S %p',
           '%d-%b-%y %H:%M:%S','%m/%d/%Y %H:%M:%S']))""")
    q("""CREATE MACRO flag(v) AS CASE WHEN upper(v) IN ('Y','1','TRUE') THEN 1
           WHEN upper(v) IN ('N','0','FALSE') THEN 0 END""")
    q("""CREATE MACRO known(v) AS CASE WHEN upper(trim(v)) NOT IN
           ('','NA','N/A','NONE','UNKNOWN','NULL','-','?','NAN') THEN upper(trim(v)) END""")
    q("""CREATE MACRO classof(v) AS CASE
           WHEN known(v) IS NULL THEN 'Unknown'
           WHEN upper(v)='ANSWERED' THEN 'Answered'
           WHEN upper(v) IN ('RNA','RING NO ANSWER','RING_NO_ANSWER','RING-NO-ANSWER')
               THEN 'RNA'
           WHEN upper(v)='BLOCKED' THEN 'Blocked'
           WHEN upper(v)='DROPPED' THEN 'Dropped'
           WHEN upper(v) LIKE 'REDIRECT%' THEN 'Redirect'
           ELSE 'Other' END""")
    q("""CREATE MACRO token(v) AS CASE WHEN regexp_full_match(v,'[A-Za-z0-9_. -]{1,80}')
            AND NOT regexp_matches(v,'[0-9]{12,}') THEN known(v) END""")
    q("""CREATE MACRO switchof(oldval,newval) AS CASE WHEN oldval is null OR newval is null
           THEN 'Unknown' WHEN oldval=newval THEN 'Same' ELSE 'Changed' END""")
    reject = ",".join(map(quote,sorted(BAD_PSAP)))
    q(f"""CREATE TABLE g AS
          WITH z AS (SELECT row_number() OVER () gid, good_id(cid) cid, stamp(t) t0,
             coalesce(test='0' and sim='0',false) real_call,token(node_raw) node0,
             token(pool_raw) pool0, first_result(psl_raw) first0,
             result_kind(psl_raw) first_status,
             regexp_matches(psl_raw,'(^|[^0-9])3002([^0-9]|$)') mentions_3002,
             case when lsr_raw in ('0','1') then cast(lsr_raw as integer) end lsr0,
             case when locate_raw in ('0','1') then cast(locate_raw as integer) end locate0,
             sent_raw, response_raw, alloc_raw, esrk_raw,carrier_raw,token(gr_route) gr_route,token(gr_provider) gr_provider,
             coalesce(exc='0',false) as ordinary,
             CASE WHEN known(fallback) IS NULL THEN NULL
               WHEN upper(fallback) LIKE 'NO FALLBACK%' THEN 0
               ELSE 1 END fb,
             case when known(fallback) is null then 'Unknown'
                  when upper(fallback) like 'NO FALLBACK%' then 'No fallback'
                  when regexp_matches(upper(fallback),'WDLS.*[^0-9]44([^0-9]|$)') then 'WDLS 44'
                  when regexp_matches(upper(fallback),'WDLS.*[^0-9]50([^0-9]|$)') then 'WDLS 50'
                  when upper(fallback) like '%WDLS%' then 'WDLS other'
                  else 'Other recorded' end reason,
             flag(default_flag) def_route,case when flag(lbr_try)=1 then 1-flag(lbr_ok) end lbr_fail,
             flag(ps_diff) ps_mismatch,flag(esrk_diff) esrk_mismatch,
             known(site_id) site,known(geo_market) market_raw,known(geo_state) state_raw,case when try_cast(sip_sec as double) between 0 and 86400
                 then try_cast(sip_sec as double) end sip_delay, try_cast(dur as double) secs,
             case when p in ('0','1') then cast(p as integer) end p2,
             case when upper(ps) not in ({reject}) then ps end ps, known(cell) cell, device(dev) dev,
             coalesce(upper(complete)='Y' and exc='0' and test='0' and sim='0'
                      and known(access) is not null and not regexp_matches(known(access),'WI[ _-]*FI'),false) as clean,
             coalesce(test='0' and sim='0' and known(access) is not null and not regexp_matches(known(access),'WI[ _-]*FI'),false) as in_scope
             FROM gr)
          SELECT *, case when secs between 0 and 86400*7 then t0+secs*interval '1 second' end t1,
                 cid is not null and count(*) over(partition by cid)=1 as uniq
          FROM z""")
    # Native IMS population is retained even when it does not have a GMLC partner.
    q(f"""CREATE TABLE im AS WITH parsed AS (
       SELECT *,leg_record(p_leg) lp,leg_record(e_leg) le,leg_record(s_leg) ls FROM ir)
       SELECT row_number() over() iid,good_id(cid) cid,session_id,device(idev) idev,
       upper(outcome) cls,stamp(it)+interval '{int(shift)} seconds' ti,known(ims_cell) icell,
       token(service_id) svc, token(term_id) term,token(legs_id) legs,token(provider_id) provider,
       usable_host(lp.host) pc, usable_host(le.host) ec, usable_host(ls.host) sbc,
       lp.code pcode, le.code ecode, ls.code scode,
       upper(trim(ls.disp))='ANSWERED' sbc_answered,
       token(route_id) esroute,
       CASE WHEN header_id IS NULL THEN NULL
            WHEN upper(header_id) LIKE '%CALL REJECTED BY USER%' THEN 'Call rejected by user'
            WHEN upper(header_id) LIKE '%USER TRIGGERED%' THEN 'User triggered'
            WHEN upper(header_id) LIKE '%USER END%CALL%' THEN 'User end call'
            WHEN regexp_matches(upper(header_id),'Q[.]850 *; *CAUSE *= *16([^0-9]|$)') THEN 'Q.850 / 16'
            ELSE 'Other text' END header_group,
       CASE WHEN signature_id IS NULL THEN NULL
            WHEN regexp_matches(upper(signature_id),'(^|!)REQUEST TERMINATED[.]487!?$') THEN 'Terminated 487'
            WHEN regexp_matches(upper(signature_id),'(^|!)ANSWERED[.][+-]?[0-9]+!?$') THEN 'Answered'
            ELSE 'Other text' END sig_group,
       p_leg is not null pseen, e_leg is not null eseen,s_leg is not null sseen
       FROM parsed""")
    q("""CREATE TABLE i AS SELECT cid,count(*) nr,min(cls) cls,min(idev) idev,
           min(ti) ti, min(iid) iid FROM im where cid is not null group by cid""")
    by_time = (f"WHEN ti is null THEN 'Bad IMS time' WHEN abs(epoch(ti-t0))>{MAX_SKEW} "
               "THEN 'Time mismatch'") if clock else "WHEN true THEN 'No IMS clock'"
    q(f"""CREATE TABLE events AS
       WITH c AS (SELECT g.gid,g.cid,g.t0,g.t1,g.dev,g.secs,g.ps,g.cell,g.clean,g.ordinary,g.p2,g.uniq,
       i.cls,i.ti,i.idev,i.iid,
       CASE WHEN NOT uniq THEN 'Nonunique or missing GMLC ID'
            WHEN nr is null THEN 'No IMS ID' WHEN nr<>1 THEN 'Multiple IMS rows'
            WHEN dev is null AND idev is null THEN 'Both keys missing'
            WHEN dev IS NULL THEN 'GMLC key missing' WHEN idev IS NULL THEN 'IMS key missing'
            WHEN dev=idev THEN 'Same' ELSE 'Different' END device_check,
       CASE WHEN NOT uniq THEN 'Bad GMLC ID' WHEN nr is null THEN 'No IMS ID'
            WHEN nr<>1 THEN 'Duplicate IMS ID'
            {by_time}
            WHEN known(cls) is null THEN 'Missing classification' ELSE 'Linked' END as link
       FROM g LEFT JOIN i USING(cid)
       WHERE t0 >= TIMESTAMP '{start}' AND t0 < TIMESTAMP '{stop}' AND in_scope)
       SELECT * EXCLUDE(cls,idev), CASE WHEN link='Linked' THEN cls END as label,
          CASE WHEN t0<TIMESTAMP '{split}' THEN 'Early' ELSE 'Later' END as period,
          date_trunc('hour',t0) as hr
       FROM c""")
    # An entirely absent source hour cannot count as evidence of no repeat.
    q(f"""CREATE TABLE availability AS
       WITH hours AS (select unnest(generate_series(timestamp '{start}',
              timestamp '{stop}' - interval '1 hour',interval '1 hour')) AS hr),
       h AS (select hr,count(*) n from events group by hr)
       select hr,coalesce(n,0) n,
         sum(case when n is null then 1 else 0 end) over(order by hr) gaps
       from hours left join h using(hr)""")
    q(f"""CREATE TABLE ordered_index AS
       WITH ordered AS (
        SELECT gid,cid,period,dev,t0,t1,secs,ps,cell,p2,clean,ordinary,uniq,link,label,iid,
          max(coalesce(t1,t0)) over(partition by dev order by t0,cid
                     rows between unbounded preceding and 1 preceding) prev_end,
          count(*) over(partition by dev,t0) as ties,
          count(*) over(partition by dev,period) as total_dev,
          lead(gid) over w ngid,lead(gid,2) over w third_gid,lead(t0,3) over w nt3,
          lead(uniq,2) over w third_valid,lead(t1) over w next_end,
          lead(t0) over w nt, lead(uniq) over w nu, lead(p2) over w np,
          lead(secs) over w nd, lead(label) over w nl, lead(cell) over w nc,
          lead(clean) over w nclean, lead(t0,2) over w nt2
        FROM events WHERE dev is not null
        WINDOW w AS (partition by dev order by t0,cid)
       ), candidates AS (
        SELECT *, epoch(nt-t1) as gap_s, t0-interval '600 seconds' lb,
               t1+interval '600 seconds' ub
        FROM ordered WHERE uniq and ordinary and t1 is not null
       )
       SELECT c.* exclude(lb,ub), CASE
         WHEN lb < TIMESTAMP '{start}' OR ub >= CASE WHEN period='Early'
           THEN TIMESTAMP '{split}' ELSE TIMESTAMP '{stop}' END THEN 'Window edge'
         WHEN a.n is null or b.n is null or a.n=0 or b.gaps<>a.gaps THEN 'Coverage gap'
         WHEN ties>1 OR gap_s<=0 THEN 'Overlapping or tied'
         WHEN prev_end is not null AND prev_end>lb THEN 'Prior activity'
         WHEN gap_s<=600 AND (not nu or nt=nt2) THEN 'Ambiguous next attempt'
         ELSE 'Eligible' END as status
       FROM candidates c left join availability a on date_trunc('hour',lb)=a.hr
                         left join availability b on date_trunc('hour',ub)=b.hr""")
    q("""CREATE VIEW seq AS SELECT * FROM ordered_index WHERE clean and link='Linked'
         and label='ANSWERED' and secs>=30 and ps is not null and p2 is not null""")
    q("""CREATE TABLE eligible AS
      SELECT gid,period,ps,cell,cast(t0 as date) dy,hour(t0) as utc_h,hour(t0)//6 block6,secs,p2,
         case when secs < 40 then floor(secs/5)*5 when secs < 60 then floor(secs/10)*10
              when secs<120 then floor(secs/30)*30 when secs<300 then floor(secs/60)*60
              when secs<600 then 300 else 600 end as band,
         coalesce(gap_s,1e20) lag_s, total_dev,
         row_number() over(partition by dev,period order by t0,cid) as seqno,
         case when cell is null or nc is null then 'Unknown cell'
              when nc=cell then 'Same cell' else 'Changed cell' end move_kind,
         case when not nclean or nd is null or nd<30 or nd>604800 or np is null then 'Unknown / short'
              when np=1 then 'P2=1' else 'P2=0' end next_p2,
         case when nl is null then 'IMS unknown' when nl='ANSWERED' then 'Answered'
              else 'Other IMS' end next_ims
      FROM seq WHERE status='Eligible'""")
    return clock

def rows(db,sql):
    return db.execute(sql).fetchall()


def fmt(x):
    if x is None: return "\u2014"
    if isinstance(x,float): return f"{x:,.2f}"
    if isinstance(x,int): return f"{x:,}"
    return escape(str(x))

def tbl(headers, records):
    if not records: return '<p class="note">No rows meet these criteria.</p>'
    cells=lambda tag,row:"<tr>"+"".join(f"<{tag}>{fmt(c)}</{tag}>" for c in row)+"</tr>"
    return '<div class="wide"><table><thead>'+cells('th',headers)+'</thead><tbody>'+''.join(
        cells("td",r) for r in records)+'</tbody></table></div>'

STYLE="""<style>
*{box-sizing:border-box}body{background:#f3f6f7;color:#192e43;font:16px/1.55 system-ui;margin:0}
main{max-width:1200px;margin:auto;padding:3vw}h1,h2{line-height:1.15;letter-spacing:-.035em}
h1{font-size:clamp(29px,4vw,48px);max-width:850px}section,details{border:1px solid #dbe3e8;
background:white;margin:16px 0;padding:clamp(14px,2.1vw,28px);border-radius:10px}
h2{font-size:23px;margin:0 0 12px}b,summary{color:#006b64;font-weight:700}summary{cursor:pointer}
.wide{overflow-x:auto}table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums;
font-size:14px;white-space:nowrap}th,td{text-align:right;padding:10px;border-bottom:1px solid #e5edee}
th{background:#eaf1f3}th:first-child,td:first-child{text-align:left}
.note{background:#fff3db;padding:12px;border-left:3px solid #c97923}.bar{background:#087c72;
display:inline-block;height:12px;margin-right:8px}.a{background:#b74b30}.small{font-size:14px;color:#536379}
</style>"""


PL_NUMBER = r"^[0-9]{1,4}(?:[.]0+)?$"
PL_DECORATED = r"^[^0-9]*([0-9]{4})(?:[.]0+)?[^0-9]*$"
# A signed value belongs to the code slot of a leg summary. The older export
# can include context, a ! delimiter and a final !. Host validation is separate.
# A second context token occurs in role!direction!disposition.code.host!.
# A host-only "na" record must not become a successful transaction.
LEG_HOST_ONLY = r"(?i)^[A-Z0-9_ -]+![A-Z0-9_ -]+!na[.][.]([^!]+)!?$"
LEG_DOTTED = (r"^(?:[A-Za-z0-9_ -]+![A-Za-z0-9_ -]+!|[^!]*!)?([^!]*?)[.]\s*([+-]?[0-9]{1,6})\s*[.]([^!]*)!?$")
LEG_SEPARATORS = ('|', ';', ',')
HOST_FORMAT = r"^[a-zA-Z0-9_-]+(?:[.][a-zA-Z0-9_-]+)*[.]?(?::[0-9]{1,5})?$"
PROBE_LIMIT = 20000

def register_formats(db):
    q=db.execute
    q(f"""CREATE MACRO result_kind(v) AS CASE
         WHEN v IS NULL THEN 'Empty'
         WHEN regexp_matches(v,{quote(PL_NUMBER)}) THEN 'Numeric'
         WHEN regexp_matches(v,{quote(PL_DECORATED)}) AND NOT regexp_matches(v,'^[-+]') THEN 'Labeled'
         WHEN regexp_matches(v,'[0-9]+[^0-9]+[0-9]+') THEN 'Multiple numbers'
         ELSE 'Unrecognized' END""")
    q(f"""CREATE MACRO first_result(v) AS CASE result_kind(v)
         WHEN 'Numeric' THEN try_cast(v AS INTEGER)
         WHEN 'Labeled' THEN try_cast(regexp_extract(v,{quote(PL_DECORATED)},1) AS INTEGER) END""")
    # Refuse IP addresses, numeric-only dotted strings and multiple coded legs
    # in one field. A missing or masked host need not discard a valid code.
    alternatives=[]
    for sep in LEG_SEPARATORS:
        d='['+sep+']'
        pat=(r'^!?([^!'+sep+r']+)'+d+r'\s*([+-]?[0-9]{1,6})\s*'+d+r'([^!'+sep+r']*)!?$')
        alternatives.append(f"WHEN regexp_matches(v,{quote(pat)}) THEN regexp_extract(v,{quote(pat)},['disp','code','host'])")
    q(f"""CREATE MACRO leg_record(v) AS CASE
         WHEN v IS NULL OR regexp_matches(v,'^!?[0-9]+([.][0-9]+){{2,}}(:[0-9]+)?!?$')
           OR regexp_matches(v,'[.][+-]?[0-9]+[.]([+-]?[0-9]+[.]|.*[.][+-]?[0-9]+[.])') THEN NULL
         WHEN regexp_matches(v,{quote(LEG_HOST_ONLY)}) THEN
           struct_pack(disp:='na',code:=NULL::VARCHAR,host:=regexp_extract(v,{quote(LEG_HOST_ONLY)},1))
         WHEN regexp_matches(v,{quote(LEG_DOTTED)}) THEN regexp_extract(v,{quote(LEG_DOTTED)},['disp','code','host'])
         {' '.join(alternatives)} END""")
    q(f"""CREATE MACRO usable_host(v) AS CASE
           WHEN regexp_matches(trim(v),{quote(HOST_FORMAT)})
            AND length(trim(v))<=253 AND NOT regexp_matches(v,'[0-9]{{12,}}')
            AND NOT regexp_matches(trim(v),'^[0-9.]+(:[0-9]+)?$')
            AND upper(trim(v)) NOT IN ('','-','NONE','UNKNOWN','NA','NAN','NULL','REDACTED','MASKED','UNAVAILABLE')
           THEN upper(regexp_replace(trim(v),'[.]?(:[0-9]+)?$','')) END""")
    q(r"""CREATE MACRO device(v) AS CASE
        WHEN length(trim(v)) BETWEEN 2 AND 512
          AND upper(trim(v)) NOT IN ('NA','N/A','N.A.','UNK','UNKNOWN','NONE','NULL','NAN',
          'NOT AVAILABLE','NOT APPLICABLE','MISSING','INVALID','MASKED','ANONYMOUS','REDACTED',
          'UNAVAILABLE','UNDEFINED','-1','NO IMEI','NO_IMEI','IMEI')
          AND regexp_matches(v,'[A-Za-z0-9]') AND NOT regexp_matches(upper(v),'^[X*#? -]+$')
          AND v<>repeat(left(v,1),length(v)) THEN v END""")
    q("""CREATE MACRO good_id(v) AS CASE WHEN upper(v) NOT IN
        ('','-','-1','?','NA','N/A','NAN','NULL','NONE','UNKNOWN','UNAVAILABLE','MASKED','REDACTED')
        THEN v END""")

def read_masters(db,folder,time_col):
    db.execute("CREATE TABLE fields(source varchar, field_key varchar, column_name varchar, found boolean)")
    read_source(db, folder / GMLC, G_COLUMNS)
    clock=read_source(db,folder / IMS,I_COLUMNS,True,time_col)
    register_formats(db)
    return clock

def format_profile(db):
    """Match the production parser on a bounded sample. Never print source values."""
    db.execute(f"""CREATE TEMP TABLE probe_g AS
           SELECT psl_raw,dev FROM gr LIMIT {PROBE_LIMIT}""")
    db.execute(f"""CREATE TEMP TABLE probe_i AS
           SELECT p_leg,e_leg,s_leg,idev FROM ir LIMIT {PROBE_LIMIT}""")
    db.execute(r"""CREATE MACRO masked_shape(v) AS
           CASE WHEN v IS NULL THEN '(empty)'
            ELSE left(regexp_replace(regexp_replace(regexp_replace(v,
                '[0-9]','#','g'),'[A-Za-z]','A','g'),'[^#A !|,.:;/_+=()<>@*{}?-]','~','g'),96) END""")
    audit,shapes,concerns=[],[],[]
    available=dict(rows(db,"SELECT field_key,found FROM fields"))
    for key in ['psl_raw','p_leg','e_leg','s_leg']:
        field={**G_EXTRA,**I_EXTRA}[key]
        if not available.get(key):
            audit.append((field,'Absent',None,None,None,None))
            continue
        if key=='psl_raw':
            detail="""SELECT psl_raw v,result_kind(psl_raw) kind,first_result(psl_raw) code,NULL::VARCHAR host FROM probe_g"""
        else:
            detail=f"""WITH x AS (SELECT {key} v,leg_record({key}) part FROM probe_i)
                 SELECT v,case when v is null then 'Empty'
                    when part.code is null and usable_host(part.host) is not null then 'Host only'
                    when part.code is null then 'Unrecognized'
                    when usable_host(part.host) is null then 'Code only' else 'Code and host' end kind,
                    part.code code,usable_host(part.host) host FROM x"""
        db.execute("CREATE OR REPLACE TEMP TABLE snippets AS "+detail)
        n,k,a,h=rows(db,"SELECT count(*),count(v),count(code),count(host) FROM snippets")[0]
        print(f'  {field}: {k:,} nonblank, {a:,} with code'+(f', {h:,} with host' if key!='psl_raw' else ''),flush=True)
        if k and not a: concerns.append(f'{escape(field)} has no readable codes in this sample.')
        if k and key!='psl_raw' and not h: concerns.append(f'{escape(field)} has no usable hosts in this sample.')
        audit.append((field,'Present',n,k,fraction(a,k),fraction(h,k) if key!='psl_raw' else None))
        shapes.extend(rows(db,f"""SELECT {quote(field)},kind,masked_shape(v) shape,count(*) n
          FROM snippets WHERE v IS NOT NULL GROUP BY kind,shape QUALIFY
          row_number() over(partition by kind order by count(*) desc,shape)<=4 ORDER BY 2,n desc,3"""))
    devices=[]
    for source,tab,field in [('GMLC','probe_g','dev'),('IMS','probe_i','idev')]:
        n,k,a,u=rows(db,f"""SELECT count(*),count({field}),count(device({field})),
            count(distinct device({field})) FROM {tab}""")[0]
        devices.append((source,n,k,a,u))
    for tab in ['snippets','probe_i','probe_g']:
        db.execute("DROP TABLE IF EXISTS "+tab)
    s=f"""<h2>Can the export fields be read?</h2><p>Up to {PROBE_LIMIT:,} records per file.
       This quick sample checks formatting only. Counts in the study tabs use the full input.
       A dash means the denominator or the field is unavailable.</p>"""
    if concerns:
        s+='<p class="note"><b>Check the current export.</b> '+' '.join(concerns)+' Review the masked formats below before interpreting coverage.</p>'
    s+=tbl(['Source column','Header','Sample','Nonblank','Code / nonblank','Host / nonblank'],audit)
    s+='<p>Only a plain numeric PL result or a single four-digit code in a label is accepted. A list of codes remains unresolved. Signed leg codes describe the export. Confirm their meaning and that hosts occupy the expected slot before interpreting paths.</p>'
    s+='<h3>Masked examples by parse status</h3><p>Up to four common formats per status. A replaces a letter and # replaces a digit. Examples stop at 96 characters. If populated fields have no parsed codes, check these delimiters against the local export.</p>'
    s+=tbl(['Column','Parse status','Masked format','Rows with this format'],shapes)
    s+='<h3>Device keys within each source</h3>'+tbl(['Source','Sample','Nonblank','Usable','Distinct usable'],devices)
    return s+'<p>Keys retain case and punctuation. Confirm they stay consistent across attempts within each file. Cross-file equality is diagnostic only. Neither raw keys nor call IDs appear here.</p>'

def preflight(db,folder,time_col):
    clock=read_masters(db,folder,time_col)
    body=format_profile(db)+local_status31(db,folder)
    timing=(f"IMS time column selected for the full run is {escape(clock)}. This sample does not validate timestamps."
            if clock else "No IMS clock selected. IMS outcomes cannot be linked until a verified clock is supplied.")
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
      <meta name="viewport" content="width=device-width,initial-scale=1"><title>E911 input check</title>
      {STYLE}</head><body><main><header><div class="eyebrow">E911 / Input check</div>
      <h1>Source formats \xb7 E911 briefing</h1><p>{timing}</p></header><section>{body}</section></main></body></html>"""


def build_episodes(db):
    """Keep unanswered, incomplete and unlinked indexes in their own categories."""
    q=db.execute
    q("""CREATE TABLE episodes AS
       SELECT o.gid,o.period,o.dev,o.t0,o.secs,o.ps,o.cell,o.clean,o.p2,o.total_dev,
              o.link, classof(o.label) flow, o.gap_s,
              coalesce(o.gap_s<=120,false) rpt120,coalesce(o.gap_s<=600,false) rpt600,
              CASE WHEN o.gap_s<=600 THEN classof(o.nl) END after_flow,
              CASE WHEN o.gap_s<=600 THEN o.ngid END nextid,
              CASE WHEN o.nt2<=o.t1+interval '600 seconds' and o.third_valid
                         and o.nt2 is distinct from o.nt3 and o.nt2>o.next_end
                   THEN o.third_gid END thirdid,
              g.fb,g.reason,g.def_route,g.lbr_fail,g.ps_mismatch,g.esrk_mismatch,g.site,g.sip_delay,
              i.pc,i.ec,i.sbc,coalesce(i.provider,g.gr_provider) AS provider,i.pcode,i.ecode,i.scode,i.svc,i.term,i.legs,
              i.sbc_answered,coalesce(i.esroute,g.gr_route) AS esroute,i.header_group,i.sig_group,
              case when o.secs<5 then '1 \xb7 <5 s' when o.secs<10 then '2 \xb7 5\u20139 s'
                   when o.secs<30 then '3 \xb7 10\u201329 s' when o.secs<60 then '4 \xb7 30\u201359 s'
                   else '5 \xb7 \u226560 s' end as duration_band
       FROM ordered_index o JOIN g ON g.gid=o.gid
       LEFT JOIN im i ON o.iid=i.iid AND o.link='Linked'
       WHERE o.status='Eligible'""")
    q("""CREATE TABLE returns AS
       SELECT x.*,n.cell as next_cell,n.ps as next_ps,i2.ec as next_ec,i2.sbc as next_sbc,
         n.fb next_fb, coalesce(i2.provider,n.gr_provider) next_provider, i2.term next_term,
         switchof(x.esroute,coalesce(i2.esroute,n.gr_route)) esroute_change, switchof(x.term,i2.term) term_change, n.reason next_reason,
         switchof(x.ps,n.ps) ps_change,switchof(x.cell,n.cell) cell_change,
         switchof(x.pc,i2.pc) pc_change,switchof(x.ec,i2.ec) ec_change,
         switchof(x.sbc,i2.sbc) sbc_change,switchof(x.provider,coalesce(i2.provider,n.gr_provider)) provider_change,
         case when t.gid is not null then classof(t.label) end third_flow,
         case when t.gid is not null then epoch(t.t0-n.t1) end gap_23,
         case when t.ps is not null and n.ps is not null and x.ps is not null then t.ps=x.ps and n.ps<>x.ps end as ps_return,
         case when i3.ec is not null and i2.ec is not null and x.ec is not null then i3.ec=x.ec and i2.ec<>x.ec end as ec_return
       FROM (select * from episodes where rpt600) x
       JOIN g n ON n.gid=x.nextid
       JOIN events ne ON ne.gid=n.gid
       LEFT JOIN im i2 ON ne.iid=i2.iid AND ne.link='Linked'
       LEFT JOIN events t ON t.gid=x.thirdid
       LEFT JOIN im i3 ON t.iid=i3.iid AND t.link='Linked'""")
    if q("select count(*) from returns").fetchone()[0]!=q(
              "select count(*) from episodes where rpt600").fetchone()[0]:
        raise ValueError("One-to-one retry linkage failed")

def rate(n,d):
    return f"{n/d:.2%}" if d and n is not None else "\u2014"

def fraction(n,d):
    return f"{n:,}/{d:,} \xb7 {rate(n,d)}" if d and n is not None else "\u2014"

def pctbars(dataset):
    # All rates use the full 0\u2013100% width so different sections are comparable.
    return ''.join(f'<div class="bc"><span>{fmt(label)}</span><div><i style="width:{100*n/d:.3f}%"></i></div>'
              f'<b>{rate(n,d)}</b></div>' for label,n,d in dataset if d)


def mme_table(db,args):
    """Keep the LSR denominator independent of completion, IMS linkage and repeat eligibility."""
    db.execute(f"""CREATE TEMP TABLE mm_all AS
       WITH base AS (SELECT gid,t0,cast(t0 as date) t0x,secs,cell,dev,fb,def_route,
            node0 node,pool0 pool,first0 rc,lsr0 lsr,locate0 loc,
            stamp(sent_raw) sent_at,stamp(response_raw) response_at,
            upper(trim(alloc_raw)) seqtext
          FROM g WHERE real_call AND uniq
          AND t0>=timestamp '{args.start}' AND t0<timestamp '{args.stop}'),
       timed AS (
          SELECT *,round(epoch(response_at-sent_at),6) delta_s,
             case when regexp_full_match(seqtext,'([0-9]{{1,6}}( *[,|;>/ -] *[0-9]{{1,6}})*|[[] *[0-9]{{1,6}}( *[,|;>/ -] *[0-9]{{1,6}})* *[]])')
                  then regexp_extract_all(seqtext,'[0-9]+') end as codes
          FROM base WHERE pool IS NOT NULL OR node IS NOT NULL)
       SELECT b.* exclude(codes,seqtext),case when delta_s>=0 and isfinite(delta_s) then delta_s end delay_s,
          case when seqtext is null then 'No sequence'
               when codes is null then 'Unparsed'
               when rc is null then 'First unknown'
               when try_cast(codes[1] as integer)<>rc then 'First differs'
               when list_contains(codes[2:],'2001') then 'Later 2001'
               else 'No observed later 2001' end as follow_code,
          classof(e.label) flow,ep.rpt120,ep.after_flow,
          case when t0x>=date '{INC_FROM}' and t0x<date '{INC_UNTIL}' then 'Incident'
               when t0x>=date '{BASE_FROM}' and t0x<date '{BASE_UNTIL}'
                   and isodow(t0x) between 2 and 5 then 'Baseline'
               when t0x>=date '{INC_UNTIL}' and t0x<date '{FOLLOW_UNTIL}' then 'Follow-up'
               else 'Context' end as phase
       FROM timed b LEFT JOIN events e ON e.gid=b.gid LEFT JOIN episodes ep ON ep.gid=b.gid""")

def mme_chart(data,location=False):
    """Only plot complete pool-days. Preserve gaps when data are unavailable."""
    if not data or not any(n and k==n for _,_,n,_,k in data): return ''
    first=min(t[1] for t in data)
    xspan=max(1,(max(t[1] for t in data)-first).days)
    mx=max([.01]+[100*y/n for _,d,n,y,k in data if n and k==n])
    metric='P2_LOCATE = 0' if location else 'first result 3002'
    svg=[f'<div class="wide"><svg role="img" aria-label="Daily {metric} rates for each pool" viewBox="0 0 900 226" style="width:100%;min-width:550px">']
    for j in range(5):
        y=184-j*40
        svg.append(f'<path d="M77 {y} H870" stroke="#dee8ec"/><text x="65" y="{y+4}" text-anchor="end" font-size="13">{mx*j/4:.3f}%</text>')
    for j in range(min(xspan+1,7) if any(t[1]!=first for t in data) else 1):
        from datetime import timedelta
        fday=round(xspan*j/min(xspan,6))
        svg.append(f'<text x="{80+785*fday/xspan}" y="209" font-size="13" text-anchor="middle">{(first+timedelta(days=fday)):%b %d}</text>')
    legend=[]
    for idx,pool in enumerate(FOCUS):
        if not any(name==pool and n and k==n for name,d,n,y,k in data): continue
        color=['#08766b','#b44928','#315e95'][idx%3]
        legend.append(f'<b style="color:{color}">\u25cf {escape(pool)}</b>')
        prev=None
        for name,d,n,y,k in data:
            if name!=pool or not n or k!=n: continue
            x=80+785*(d-first).days/xspan
            py=184-160*100*y/n/mx
            if prev and (d-prev[0]).days==1:
                svg.append(f'<path d="M{prev[1]} {prev[2]} L{x} {py}" stroke="{color}" stroke-width="2.4"/>')
            svg.append(f'<circle cx="{x}" cy="{py}" r="3.5" fill="{color}"><title>{escape(name)} \xb7 {d} \xb7 {y}/{n} \xb7 {rate(y,n)}</title></circle>')
            prev=(d,x,py)
    return ' &nbsp; '.join(legend)+''.join(svg)+'</svg></div>'

I_CAUSE31 = dict(reg_raw='REGISTER_PCSCF_REASONCODES', reg_status='REGISTER_PCSCF_STATUS',
        reg_count='COUNT_OF_REGISTER_PCSCF', p_leg2='ORIG_PCSCF_2', e_leg2='ORIG_E_CSCF_2',
        s_leg2='TERM_E911_SBC_2', a_leg='ORIG_SCC_AS_1', a_leg2='ORIG_SCC_AS_2')
C31_SLOTS = [('p1','p_leg','P-CSCF 1'),('p2c','p_leg2','P-CSCF 2'),
             ('e1','e_leg','E-CSCF 1'),('e2','e_leg2','E-CSCF 2'),
             ('a1','a_leg','SCC AS 1'),('a2','a_leg2','SCC AS 2'),
             ('s1','s_leg','SBC 1'),('s2','s_leg2','SBC 2')]
C31_CODES = ('300','-300','380','401','403','487')

def prepare_causes31(db):
    """Collapse all codes before linking the first and next call. No raw header in the report."""
    q=db.execute
    # A 120-second repeat cannot also be a new index after ten quiet minutes.
    # Link status already requires a unique CID in both source files, an acceptable
    # clock difference, and a named classification. Joining via row order is unsafe.
    q("""CREATE TEMP TABLE c31_keys AS
          WITH wanted AS (
           SELECT gid, false is_retry FROM episodes WHERE link='Linked' AND svc='VOLTE' AND flow='RNA' AND term IN ('E911_SR','E911_PR')
           )
          SELECT w.gid,w.is_retry,v.cid FROM wanted w JOIN events v USING(gid)
           WHERE v.link='Linked'""")
    # Keep exact signed slots. Never search an arbitrary string for a three-digit
    # substring, which would match host names, ports, identifiers and other codes.
    codes=', '.join(f'leg_record({k}) AS {v}_leg, {k} IS NOT NULL AS seen_{v}'
                    for v,k,_ in C31_SLOTS)
    q(rf"""CREATE TEMP TABLE c31_raw AS
         WITH pieces AS (
           SELECT k.gid,k.is_retry,{codes},
            reg_raw IS NOT NULL seen_rg,reg_status IS NOT NULL seen_rs,
            signature_id IS NOT NULL seen_sig,header_id IS NOT NULL seen_hdr,
            try_cast(reg_count AS INTEGER) nr,
            CASE WHEN regexp_full_match(reg_raw,'[+-]?[0-9]{{1,6}}(\s*[,;|]\s*[+-]?[0-9]{{1,6}})*')
                 THEN regexp_extract_all(reg_raw,'[+-]?[0-9]{{1,6}}') END AS rg_slots,
            regexp_extract_all(reg_status,'(?:^|!)[A-Za-z][^!.|;]*[.]([+-]?[0-9]{{1,6}})[.][^!;|]*',1) AS rs_slots,
            nullif(regexp_extract(signature_id,'(?:^|!)[A-Za-z][^!.|;]*[.]([+-]?[0-9]{{1,6}})!?$',1),'') AS sig,
            regexp_extract_all(regexp_replace(header_id,'([,|])','\1\1','g'),'(?i)(?:^|[,|])\s*SIP\s*;\s*cause\s*=\s*([+-]?[0-9]{{1,6}})\s*(?:;|$|,|[|])',1) AS sip_set,
            regexp_extract_all(regexp_replace(header_id,'([,|])','\1\1','g'),'(?i)(?:^|[,|])\s*Q[.]850\s*;\s*cause\s*=\s*([+-]?[0-9]{{1,6}})\s*(?:;|$|,|[|])',1) AS q_set,
            regexp_extract_all(regexp_replace(header_id,'([,|])','\1\1','g'),'(?i)(?:^|[,|])\s*RELEASE_CAUSE\s*;\s*cause\s*=\s*([+-]?[0-9]{{1,6}})\s*(?:;|$|,|[|])',1) AS rel_set
           FROM ir JOIN c31_keys k ON ir.cid=k.cid
         )
         SELECT * EXCLUDE({','.join(v+'_leg' for v,_,_ in C31_SLOTS)}),
          {','.join(v+'_leg.code AS '+v for v,_,_ in C31_SLOTS)},
          upper(trim(s1_leg.disp))='ANSWERED' AS s1_ans,
          upper(trim(s2_leg.disp))='ANSWERED' AS s2_ans,
          upper(trim(p1_leg.disp))='ANSWERED' AS p1_ans
         FROM pieces""")
    if q("SELECT count(*) FROM c31_raw").fetchone()[0]!=q("SELECT count(*) FROM c31_keys").fetchone()[0]:
        raise ValueError('Cause analysis changed linked call counts. Check optional IMS data uniqueness.')
    q('DROP TABLE c31_keys')
    # Combine evidence across registration columns only, preserving source
    # sequence disagreement for audit. List membership counts codes once per call.
    main_codes=','.join(v for v,_,_ in C31_SLOTS)+',sig'
    tests=', '.join(f"""CASE WHEN k_call THEN list_contains(call_list,'{v}') END
                          AS any{v.replace('-','neg')}""" for v in C31_CODES)
    q(f"""CREATE TEMP TABLE c31_values AS WITH merged AS (
       SELECT *,list_concat(rg_slots,rs_slots) reg_list,
           list_concat(list_distinct([{main_codes}]),sip_set) call_list,
           len(rs_slots)>0 AND len(rg_slots)>0 AND rs_slots<>rg_slots AS reg_diff,
           coalesce(len(rg_slots),0)+coalesce(len(rs_slots),0)>0 AS k_reg
       FROM c31_raw), flags AS (
        SELECT *,len(call_list)>0 AS k_call,
          CASE WHEN k_reg THEN list_contains(reg_list,'401') END reg401,
          CASE WHEN k_reg THEN list_contains(reg_list,'403') END reg403,
          CASE WHEN k_reg THEN list_contains(reg_list,'380') END reg380,
          CASE WHEN k_reg THEN list_contains(reg_list,'300') END reg300,
          CASE WHEN k_reg THEN list_contains(reg_list,'-300') END regneg300,
          CASE WHEN k_reg THEN list_contains(reg_list,'487') END reg487
        FROM merged)
       SELECT * EXCLUDE(reg_list,call_list), {tests},
          CASE WHEN reg401 AND reg403 THEN '401 + 403'
               WHEN reg403 THEN '403 without 401' WHEN reg401 THEN '401 without 403'
               WHEN k_reg THEN 'Other codes' WHEN seen_rg OR seen_rs THEN 'Unparsed'
               ELSE 'Unavailable' END reg_group,
          CASE WHEN (s1_ans OR s2_ans) AND (p1='487' OR p2c='487') THEN 'P 487 / SBC Answered'
               WHEN (s1_ans OR s2_ans) AND p1_ans THEN 'P1 and SBC Answered'
               WHEN (s1_ans OR s2_ans) AND coalesce(p1,p2c) IS NOT NULL THEN 'Other P / SBC Answered'
               WHEN s1_ans OR s2_ans THEN 'No P code / SBC Answered'
               WHEN coalesce(s1,s2) IS NULL THEN 'No SBC code'
               WHEN coalesce(p1,p2c) IS NULL THEN 'No P code'
               ELSE 'Other SBC' END pair_group
       FROM flags""")
    q("DROP TABLE c31_raw")
    q("""CREATE TEMP TABLE cause_by_call AS SELECT c.* EXCLUDE(is_retry),e.period,e.flow,e.rpt120,e.after_flow,
        n.reg_group AS next_reg_group,n.pair_group AS next_pair_group,n.any380 AS next380,
        n.p1 AS next_p1,n.s1 AS next_s1,n.reg403 AS next403,n.reg401 AS next401
        FROM (SELECT * FROM c31_values WHERE NOT is_retry) c JOIN episodes e USING(gid)
        LEFT JOIN (SELECT * FROM c31_values WHERE is_retry) n ON e.rpt120 AND e.nextid=n.gid""")
    q("DROP TABLE c31_values")
    actual=q("SELECT count(*),count(DISTINCT gid) FROM cause_by_call").fetchone()
    if actual!=(q("SELECT count(*) FROM episodes WHERE link='Linked' AND svc='VOLTE' AND flow='RNA' AND term IN ('E911_SR','E911_PR')").fetchone()[0],)*2:
        raise ValueError('Expected exactly one cause record per eligible linked initial call.')



import os
import re
from contextlib import closing
from datetime import timedelta, timezone
I_EXTRA.update(I_CAUSE31)
G_EXTRA.update(esrk_raw='ESRK',carrier_raw='CARRIER',gr_route='ROUTE_ESINET',gr_provider='ESINET_PROVIDER')
SR31='INTRADO_PSAP_ID SR_NAME SR_CLLI SR_POINTCODE START_ESRK END_ESRK VERIFICATION_RESULTS'.split()
PS31='PSAPID CARRIER DATA_DATE ESINET_SERVED_PSAP LOCATION_BASED_ROUTING LBR_TIMEOUT ESRN ESRN2'.split()
IMS31={k:v for k,v in I_EXTRA.items() if k not in ('session_id','ims_cell','legs_id')}
GMLC31=dict(G_EXTRA)
ROUTE31={k:I_EXTRA[k] for k in ('route_id','provider_id')}
# Optional enriched view must have a real per-call key. A grouped PSAP export cannot join.
FEEDS31={
    'sr_ref':('E911.E911_BW_ESRK_AUDITING','e911_bw_esrk_auditing.csv',SR31),
    'ps_ref':('E911.INTRADO_PSAP','intrado_psap.csv',PS31),
    'ims':('IMS911.E911_LTE_MASTER_IMS','ims_extra_v31.csv',IMS31),
    'gmlc':('E911.E911_LTE_MASTER_GMLC','gmlc_extra_v31.csv',GMLC31),
    'route':('','route_extra_v31.csv',ROUTE31)}
OVERRIDES31={'sr_ref':'E911_SR_TABLE','ps_ref':'E911_PSAP_TABLE','ims':'E911_IMS_TABLE',
             'gmlc':'E911_GMLC_TABLE','route':'E911_ROUTE_TABLE'}
class Input31(Exception):
    """Raised only with a fixed diagnostic. Never include a connection string."""
def err31(exc):
    # Do not display a driver exception, a query bind, a row, or a DSN.
    code=re.search(r'\b(?:ORA|DPI|DPY)-[0-9]{3,6}\b',str(exc))
    return code[0] if code else type(exc).__name__

def setting31(cfg,*keys):
    return next((cfg[k] for k in keys if cfg.get(k)),'')

def oracle_config31(args,folder):
    if args.oracle=='off': return {}
    specific=getattr(args,'env_file',None)
    candidates=[specific] if specific else [Path(__file__).resolve().parent/'.env',Path.cwd()/'.env',
                                           folder.parent/'.env',folder/'.env']
    env=next((p for p in candidates if p.is_file()),None)
    if specific and not env: raise Input31('The requested .env file does not exist.')
    cfg={}
    if env:
        try:
            from dotenv import dotenv_values
            cfg=dict(dotenv_values(env,encoding='utf-8-sig',interpolate=False))
        except Exception as e:
            raise Input31('Cannot read .env. Check its encoding and install python-dotenv. '+err31(e)) from None
    # Auto mode requires a .env file, so unrelated shell settings alone cannot trigger a connection.
    if not env and args.oracle=='auto' and not getattr(args,'oracle_check',False): return {}
    # Do not edit the process environment. Explicit nonempty process settings override like-named keys.
    cfg.update({k:v for k,v in os.environ.items() if v and k.startswith(('ORACLE_','E911_','DB_','ORA_','ENMT_'))})
    return cfg

def oracle_connect31(cfg):
    user=setting31(cfg,'ORACLE_USER','ORACLE_USERNAME','DB_USER','DB_USERNAME','ORA_USER','ENMT_USER','USERNAME_DB')
    password=setting31(cfg,'ORACLE_PASSWORD','ORACLE_PWD','ORACLE_PASS','DB_PASSWORD','DB_PWD','DB_PASS','ORA_PASSWORD','ENMT_PASSWORD')
    dsn=setting31(cfg,'ORACLE_DSN','DB_DSN','ORA_DSN','ENMT_DSN','ORACLE_CONNECT_STRING','DB_CONNECT_STRING')
    host=setting31(cfg,'ORACLE_HOST','DB_HOST','ORA_HOST','ENMT_HOST')
    service=setting31(cfg,'ORACLE_SERVICE_NAME','DB_SERVICE_NAME','ORACLE_SERVICE','DB_SERVICE','ORA_SERVICE','ENMT_SERVICE_NAME')
    sid=setting31(cfg,'ORACLE_SID','DB_SID')
    if not (user and password and (dsn or (host and (service or sid)))):
        raise Input31('Missing Oracle login or DSN. Use ORACLE_USER, ORACLE_PASSWORD and ORACLE_DSN, or host, port and service.')
    try:
        import oracledb
    except ImportError:
        raise Input31('Install oracledb and python-dotenv to enable Oracle.') from None
    try:
        if cfg.get('ORACLE_CLIENT_LIB_DIR'):
            oracledb.init_oracle_client(lib_dir=cfg['ORACLE_CLIENT_LIB_DIR'])
        if not dsn:
            port=int(setting31(cfg,'ORACLE_PORT','DB_PORT','ORA_PORT','ENMT_PORT') or 1521)
            dsn=oracledb.makedsn(host,port,**({'service_name':service} if service else {'sid':sid}))
        opts={'user':user,'password':password,'dsn':dsn}
        if cfg.get('ORACLE_CONFIG_DIR'): opts['config_dir']=cfg['ORACLE_CONFIG_DIR']
        return oracledb.connect(**opts)
    except Exception as e:
        raise Input31('Oracle connection unavailable. '+err31(e)) from None

def table31(cfg,key):
    full=(cfg.get(OVERRIDES31[key]) or FEEDS31[key][0]).strip().upper()
    if full and not re.fullmatch(r'[A-Z][A-Z0-9_$#]{0,127}\.[A-Z][A-Z0-9_$#]{0,127}',full):
        raise Input31('Expected OWNER.TABLE in '+OVERRIDES31[key])
    return full

def meta31(conn,full):
    owner,table=full.split('.')
    with closing(conn.cursor()) as cur:
        cur.execute("""SELECT COLUMN_NAME,DATA_TYPE FROM ALL_TAB_COLUMNS
            WHERE OWNER=:owner AND TABLE_NAME=:tab""",dict(owner=owner,tab=table))
        return {str(n):str(t).upper() for n,t in cur}

def query31(key,full,meta,start,stop,needed=None):
    # Identifier sets come from fixed mappings. Source names are validated separately.
    if not re.fullmatch(r'[A-Z][A-Z0-9_$#]{0,127}\.[A-Z][A-Z0-9_$#]{0,127}',full):
        raise Input31('Invalid Oracle table identifier.')
    schema=FEEDS31[key][2]
    cols=list(schema if isinstance(schema,list) else schema.values())
    cols=[c for c in cols if c in meta and (needed is None or c in needed)]
    if not cols: raise Input31('No compatible supplementary columns.')
    params={}
    where=''
    if key=='sr_ref':
        if 'INTRADO_PSAP_ID' not in cols or 'SR_NAME' not in cols:
            raise Input31('Missing INTRADO_PSAP_ID or SR_NAME.')
    elif key=='ps_ref':
        if 'PSAPID' not in cols or not meta.get('DATA_DATE','').startswith(('DATE','TIMESTAMP')):
            raise Input31('Missing PSAPID or typed DATA_DATE.')
        # Retain last snapshot before start plus all changes in-window, including ties.
        partition='PSAPID'+(',CARRIER' if 'CARRIER' in cols else '')
        m=','.join(cols)
        sql=f"""SELECT {m} FROM (SELECT {m},
              MAX(CASE WHEN DATA_DATE < :ts_from THEN DATA_DATE END)
              OVER(PARTITION BY {partition}) AS PREV_DT
              FROM {full} WHERE DATA_DATE < :ts_to)
              WHERE DATA_DATE >= :ts_from OR DATA_DATE = PREV_DT"""
        return sql,dict(ts_from=start,ts_to=stop),cols
    else:
        if 'UNIQ911_CID' not in meta: raise Input31('No UNIQ911_CID. Grouped or device-based joins are disabled.')
        clocks=('CALL_BEGIN_TIME_UTC','CALL_DATE_UTC') if key=='gmlc' else ('CALL_DATE_UTC','CALL_BEGIN_TIME_UTC')
        col=next((k for k in clocks if meta.get(k,'').startswith(('DATE','TIMESTAMP'))),None)
        if not col: raise Input31('No typed UTC date for a bounded call query.')
        cols=['UNIQ911_CID',*cols]
        # IMS date partition and GMLC start can straddle midnight.
        pad=timedelta(days=1) if key!='gmlc' else timedelta(0)
        params=dict(ts_from=start-pad,ts_to=stop+pad)
        where=f' WHERE {col} >= :ts_from AND {col} < :ts_to AND UNIQ911_CID IS NOT NULL'
    return 'SELECT '+','.join(cols)+' FROM '+full+where,params,cols

def route_sources31(conn,cfg):
    """Describe possible sources in the primary two schemas. Never select rows from a guessed view."""
    if cfg.get('E911_ROUTE_TABLE'): return
    owners=[table31(cfg,k).split('.')[0] for k in ('ims','sr_ref')]
    try:
        with closing(conn.cursor()) as cur:
            cur.execute("""SELECT OWNER,TABLE_NAME FROM ALL_TAB_COLUMNS
                WHERE OWNER IN (:ims_owner,:sr_owner) AND COLUMN_NAME IN
                   ('UNIQ911_CID','ROUTE_ESINET','CALL_DATE_UTC','CALL_BEGIN_TIME_UTC')
                GROUP BY OWNER,TABLE_NAME
                HAVING MAX(CASE WHEN COLUMN_NAME='UNIQ911_CID' THEN 1 ELSE 0 END)=1
                   AND MAX(CASE WHEN COLUMN_NAME='ROUTE_ESINET' THEN 1 ELSE 0 END)=1
                   AND MAX(CASE WHEN COLUMN_NAME IN ('CALL_DATE_UTC','CALL_BEGIN_TIME_UTC')
                        AND (DATA_TYPE='DATE' OR DATA_TYPE LIKE 'TIMESTAMP%') THEN 1 ELSE 0 END)=1
                ORDER BY OWNER,TABLE_NAME""",dict(ims_owner=owners[0],sr_owner=owners[1]))
            choices=[o+'.'+t for o,t in cur if re.fullmatch(r'[A-Z][A-Z0-9_$#]{0,127}',t)]
        if choices:
            print('Possible ROUTE_ESINET sources with a call ID and UTC date: '+', '.join(choices[:25]))
            print('Use E911_ROUTE_TABLE only for a verified call-level source if the master lacks route data.')
        else:
            print('No separate ROUTE_ESINET source confirmed. A grouped PSAP summary cannot fill call-level routes.')
    except Exception as exc:
        print('Optional route inventory unavailable: '+err31(exc))

def oracle_check31(args,folder):
    cfg=oracle_config31(args,folder)
    with closing(oracle_connect31(cfg)) as conn:
        unavailable=[]
        for key in FEEDS31:
            full=table31(cfg,key)
            if not full: continue
            try:
                meta=meta31(conn,full)
                sql,bind,names=query31(key,full,meta,datetime.fromisoformat(args.start),datetime.fromisoformat(args.stop))
                with closing(conn.cursor()) as cur:
                    cur.execute('SELECT * FROM ('+sql+') WHERE 1=0',bind)
                print(key+' accessible: '+', '.join(names))
                spec=FEEDS31[key][2]
                missing=set(spec if isinstance(spec,list) else spec.values())-set(names)
                if missing: print('  Absent: '+', '.join(sorted(missing)))
            except Exception as e:
                print(key+' unavailable: '+(str(e) if isinstance(e,Input31) else err31(e)))
                if key in ('ims','sr_ref','ps_ref') or cfg.get(OVERRIDES31[key]): unavailable.append(key)
        route_sources31(conn,cfg)
        if unavailable: raise Input31('Check table names and read access for '+', '.join(unavailable))
    print('Oracle metadata check complete. No call records extracted.')

def oracle_value31(v):
    if hasattr(v,'read'): v=v.read()
    if isinstance(v,datetime):
        if v.tzinfo: v=v.astimezone(timezone.utc).replace(tzinfo=None)
        return v.isoformat(' ')
    if isinstance(v,date): return v.isoformat()
    return v

def stream31(conn,plan,path):
    sql,bind,names=plan
    n=0
    with closing(conn.cursor()) as cur,path.open('x',encoding='utf-8',newline='') as dest:
        cur.arraysize=1000
        cur.execute(sql,bind)
        w=csv.writer(dest)
        w.writerow(names)
        while True:
            chunk=cur.fetchmany(1000)
            if not chunk: break
            w.writerows(tuple(oracle_value31(v) for v in row) for row in chunk)
            n+=len(chunk)
            if n%500000==0: print(f'  {n:,} supplementary rows read',flush=True)
    return n

def empty_refs31(db):
    for key,names in (('sr_ref',SR31),('ps_ref',PS31)):
        db.execute('CREATE TEMP TABLE IF NOT EXISTS '+key+' ('+
                   ','.join(ident(c)+' VARCHAR' for c in names)+')')
    db.execute('CREATE TEMP TABLE IF NOT EXISTS source_log31(feed VARCHAR,source_kind VARCHAR,info VARCHAR)')
def input_log31(db,name,src,info):
    db.execute('INSERT INTO source_log31 VALUES (?,?,?)',[name,src,info])
    print(f'  {name} \xb7 {src} \xb7 {info}',flush=True)

def supplement31(db,path,key):
    """Project only whitelisted columns. Reject duplicate extra call IDs instead of choosing a row."""
    spec=FEEDS31[key][2]
    scan="read_csv("+quote(path.as_posix())+",header=true,all_varchar=true,delim=',',ignore_errors=false,sample_size=20000)"
    byname={n.strip().upper():n for (n,*_) in rows(db,'DESCRIBE SELECT * FROM '+scan)}
    def field(name):
        return "nullif(trim("+ident(byname[name])+"),'')" if name in byname else 'NULL::VARCHAR'
    if isinstance(spec,list):
        required=('INTRADO_PSAP_ID','SR_NAME') if key=='sr_ref' else ('PSAPID','DATA_DATE')
        if not set(required)<=set(byname): raise Input31('Missing '+', '.join(c for c in required if c not in byname))
        cols=','.join(field(c) for c in spec)
        db.execute('INSERT INTO '+key+' SELECT '+cols+' FROM '+scan)
        n=rows(db,'SELECT count(*) FROM '+key)[0][0]
        return f'{n:,} reference rows. Fields available '+', '.join(c for c in spec if c in byname)
    master='gr' if key=='gmlc' else 'ir'
    keys=[k for k,c in spec.items() if c in byname]
    if 'UNIQ911_CID' not in byname or not keys: raise Input31('Requires UNIQ911_CID and at least one mapped field.')
    projection=','.join(field(spec[k])+' AS '+ident(k) for k in keys)
    db.execute('CREATE OR REPLACE TEMP TABLE extra_feed31 AS SELECT good_id('+field('UNIQ911_CID')+
               ') AS cid,'+projection+' FROM '+scan)
    n,known,distinct=rows(db,'SELECT count(*),count(cid),count(distinct cid) FROM extra_feed31')[0]
    if not n: db.execute('DROP TABLE extra_feed31'); return 'No records in the source window.'
    filled=' OR '.join(f'(m.{k} is null and a.{k} is not null)' for k in keys)
    conflict=' OR '.join(f'(m.{k}<>a.{k})' for k in keys)
    replacement=','.join(f'coalesce(m.{k},a.{k}) AS {k}' for k in keys)
    # Materialize once so the master and enrichment are not rescanned for every study.
    stage='joined_'+key+'31'
    db.execute(f"""CREATE TEMP TABLE {stage} AS
        WITH duplicate_master AS (SELECT cid FROM {master} WHERE cid IS NOT NULL
            GROUP BY cid HAVING count(*)>1),
        usable AS (SELECT * FROM extra_feed31 ANTI JOIN duplicate_master USING(cid) WHERE cid IS NOT NULL
            QUALIFY count(*) OVER (PARTITION BY cid)=1)
        SELECT m.* REPLACE({replacement}),a.cid IS NOT NULL extra_match,
           coalesce(({filled}),false) filled31, coalesce(({conflict}),false) conflict31
        FROM {master} m LEFT JOIN usable a ON good_id(m.cid)=a.cid""")
    matched,add,diff=rows(db,f"""SELECT count(*) FILTER(WHERE extra_match),
        count(*) FILTER(WHERE filled31),count(*) FILTER(WHERE conflict31) FROM {stage}""")[0]
    db.execute(f'CREATE OR REPLACE VIEW {master} AS SELECT * EXCLUDE(extra_match,filled31,conflict31) FROM {stage}')
    db.execute('DROP TABLE extra_feed31')
    # The fields registry is used by diagnostics on the effective data.
    db.executemany('UPDATE fields SET found=true WHERE field_key=?',[(k,) for k in keys])
    return (f'{n:,} extra rows, {n-known:,} invalid IDs, {known-distinct:,} duplicate rows beyond first. '
            f'Repeated keys in either source excluded from enrichment. {matched:,} matching master rows, {add:,} filled, '
            f'{diff:,} with conflicts. Master values retained. Columns '+', '.join(spec[k] for k in keys))

def sources31(db,folder,args,work):
    empty_refs31(db)
    cfg=oracle_config31(args,folder)
    conn=None
    try:
        if args.oracle!='off':
            try:
                conn=oracle_connect31(cfg)
                input_log31(db,'Oracle','Connected','Read-only SELECT statements. Temporary extracts stay local.')
            except Input31 as e:
                if args.oracle=='required': raise
                input_log31(db,'Oracle','Unavailable',str(e))
        else:
            input_log31(db,'Oracle','Off','Local sources only.')
        for key,(_,filename,spec) in FEEDS31.items():
            path=folder/filename
            kind='Local CSV' if path.is_file() else 'Oracle'
            try:
                if kind=='Oracle':
                    full=table31(cfg,key)
                    if not conn or not full:
                        input_log31(db,key,'Skipped','No local supplement or configured database source.')
                        continue
                    meta=meta31(conn,full)
                    if not meta: raise Input31('Table unavailable through ALL_TAB_COLUMNS.')
                    needed=None
                    if isinstance(spec,dict):
                        # Sample to avoid a full duplicate read of already populated masters.
                        view='gr' if key=='gmlc' else 'ir'
                        counts=rows(db,'SELECT '+','.join('count('+k+')' for k in spec)+
                            f' FROM (SELECT * FROM {view} LIMIT 20000)')[0]
                        needed={c for (k,c),n in zip(spec.items(),counts) if n==0 or args.fill_blanks}
                        if needed.difference(meta):
                            input_log31(db,key,'Absent columns',', '.join(sorted(needed.difference(meta))))
                        if not needed.intersection(meta):
                            input_log31(db,key,'Skipped','No new available columns. Use --fill-blanks to check partial blanks.')
                            continue
                    plan=query31(key,full,meta,datetime.fromisoformat(args.start),datetime.fromisoformat(args.stop),needed)
                    path=work/(key+'_temp.csv')
                    print('Reading Oracle '+key+' ...',flush=True)
                    n=stream31(conn,plan,path)
                    if not n:
                        input_log31(db,key,kind,'No rows in the selected window.')
                        path.unlink(missing_ok=True)
                        continue
                message=supplement31(db,path,key)
                input_log31(db,key,kind,message)
            except Exception as e:
                msg=str(e) if isinstance(e,Input31) else err31(e)
                # A malformed supplied CSV, or a local processing failure, is never silently skipped.
                if kind=='Local CSV' or isinstance(e,duckdb.Error) or isinstance(e,OSError):
                    raise Input31('Unable to load '+key+' ('+msg+'). Check CSV format, fields and available disk space.') from None
                if args.oracle=='required' and (key in ('ims','sr_ref','ps_ref') or cfg.get(OVERRIDES31[key])):
                    raise Input31(key+' unavailable. '+msg) from None
                input_log31(db,key,'Unavailable',msg)
            finally:
                if kind=='Oracle' and path.parent==work: path.unlink(missing_ok=True)
    finally:
        if conn is not None: conn.close()



def local_status31(db,folder):
    body='<h3>Presentation inputs</h3><p>This preflight reads the two local masters before database enrichment. Run --oracle-check to inspect Oracle column access separately.</p>'
    body+=tbl(['Optional CSV','Available'],[(filename,'Yes' if (folder/filename).is_file() else 'No')
             for _,filename,_ in FEEDS31.values()])
    body+=tbl(['Geography reference','Available'],[('site_reference.csv','Yes' if (folder/'site_reference.csv').is_file() else 'No')])
    fields=[*I_CAUSE31,'site_id','geo_market','geo_state','route_id','provider_id','header_id','signature_id','esrk_raw','carrier_raw','gr_route','gr_provider']
    data=[]
    for name,view,extras in [('IMS','ir',I_EXTRA),('GMLC','gr',G_EXTRA)]:
        keys=[k for k in fields if k in extras]
        names=rows(db,"SELECT field_key FROM fields WHERE found AND source="+quote(name))
        counts=rows(db,"SELECT count(*),"+','.join(f'count({k})' for k in keys)+f' FROM (SELECT * FROM {view} LIMIT {PROBE_LIMIT})')[0]
        data.extend([(name,extras[k],'Present' if (k,) in names else 'Absent',fraction(n,counts[0]) if (k,) in names else None)
                  for k,n in zip(keys,counts[1:])])
    return body+tbl(['Master','Column','Header','Nonblank in sample'],data)

def geo32(db, folder, args):
    """Resolve the setup site and geography once per master row before grouping calls."""
    path=Path(folder)/'site_reference.csv'
    q=db.execute
    q('CREATE OR REPLACE TEMP TABLE ref32(cell VARCHAR, site VARCHAR, market VARCHAR, state VARCHAR)')
    if path.is_file():
        names=('SETUP_ECGI_DEC','USID','MARKET','STATE')
        try:
            with path.open('r',encoding='utf-8-sig',newline='') as fp:
                header=next(csv.reader(fp),[])
            cols={v.strip().upper():v for v in header}
            if len(cols)!=len(header) or not set(names[:2]).intersection(cols) or len(set(names).intersection(cols))<2:
                raise Input31('site_reference.csv needs distinct headers, a SETUP_ECGI_DEC or USID key, and at least one more column among SETUP_ECGI_DEC, USID, MARKET and STATE.')
            vals=[f'known({ident(cols[k])})' if k in cols else 'NULL::VARCHAR' for k in names]
            vals[:2]=[f"CASE WHEN {v} NOT IN ('0','-1') THEN {v} END" for v in vals[:2]]
            q('INSERT INTO ref32 SELECT '+','.join(vals)+
              " FROM read_csv(?, header=true, all_varchar=true, delim=',', ignore_errors=false)",[str(path)])
        except (OSError, UnicodeError, csv.Error, duckdb.Error):
            raise Input31('Check site_reference.csv for readable UTF-8, consistent comma-separated columns and valid headers.') from None
    # Group each lookup key separately. Ambiguous cell-to-site mappings never supply a site.
    for key in ('cell','site'):
        q(f"""CREATE OR REPLACE TEMP TABLE ref32_{key} AS
           SELECT {key} AS k, min(site) sid, min(market) mk, min(state) st,
                  min(site)<>max(site) AS multi_site,
                  coalesce(min(market)<>max(market),false) OR coalesce(min(state)<>max(state),false) AS multi_geo
           FROM ref32 WHERE {key} IS NOT NULL GROUP BY {key}""")
    nr,empty,dup=rows(db,"""SELECT count(*),count(*) FILTER(WHERE cell IS NULL AND site IS NULL),
           count(*)-count(DISTINCT (cell,site,market,state)) FROM ref32""")[0]
    nc,bc=rows(db,"SELECT count(*),count(*) FILTER(WHERE multi_site OR multi_geo) FROM ref32_cell")[0]
    ns,bs=rows(db,"SELECT count(*),count(*) FILTER(WHERE multi_geo) FROM ref32_site")[0]
    # Never combine a direct market with a conflicting reference state or vice versa.
    q("""CREATE OR REPLACE TEMP TABLE geo_stage32 AS
        WITH first_match AS (
          SELECT g.gid,g.t0,g.real_call, g.market_raw gm,g.state_raw gs,
             CASE WHEN g.site NOT IN ('0','-1') THEN g.site END orig,
             c.sid,c.mk,c.st,coalesce(c.multi_site,false) multi_site,coalesce(c.multi_geo,false) multi_geo,
             coalesce(orig<>c.sid,false) bad_site
          FROM g LEFT JOIN ref32_cell c ON g.cell=c.k
        ), resolved AS (
          SELECT *,coalesce(orig,CASE WHEN NOT multi_site THEN sid END) site,
                 NOT (multi_site OR multi_geo OR bad_site) cell_ok FROM first_match
        ), joined AS (
          SELECT a.*,b.mk um,b.st us,coalesce(b.multi_geo,false) multi_usid,
            coalesce(gm,CASE WHEN cell_ok THEN a.mk END) cm,
            coalesce(gs,CASE WHEN cell_ok THEN a.st END) cs,
            cell_ok AND (coalesce(gm<>a.mk,false) OR coalesce(gs<>a.st,false)) bad_cell,
            NOT multi_usid AND (coalesce(cm<>um,false) OR coalesce(cs<>us,false)) bad_usid
          FROM resolved a LEFT JOIN ref32_site b ON a.site=b.k
        )
        SELECT gid,t0,real_call,orig,gm,gs,site,
          CASE WHEN bad_cell OR bad_site THEN gm WHEN multi_usid OR bad_usid THEN cm ELSE coalesce(cm,um) END market,
          CASE WHEN bad_cell OR bad_site THEN gs WHEN multi_usid OR bad_usid THEN cs ELSE coalesce(cs,us) END state,
          (bad_cell OR bad_site OR bad_usid) geo_conflict,
          (multi_site OR multi_geo OR multi_usid) ambiguous
        FROM joined""")
    if q('SELECT (SELECT count(*) FROM geo_stage32)<>(SELECT count(*) FROM g)').fetchone()[0]:
        raise ValueError('Geographic lookup changed master row count.')
    q('CREATE OR REPLACE TEMP TABLE geo32 AS SELECT gid,site,market,state FROM geo_stage32')
    n,a,b,d,u,m,s,conf,amb=q("""SELECT count(*),count(orig),count(gm),count(gs),
        count(site),count(market),count(state),count(*) FILTER(WHERE geo_conflict), count(*) FILTER(WHERE ambiguous)
        FROM geo_stage32 WHERE real_call AND t0>=?::TIMESTAMP AND t0<?::TIMESTAMP""",[args.start,args.stop]).fetchone()
    for name in ('geo_stage32','ref32_cell','ref32_site','ref32'):
        q('DROP TABLE '+name)
    html='<section><h2>Can we identify the serving site, market and state?</h2>'
    html+=f'<p>Coverage among {n:,} non-test, non-simulation GMLC rows in the selected dates before episode filters. Geography describes the setup network. A destination may serve callers from other areas.</p>'
    html+=tbl(['Origin field','GMLC before lookup','Added by reference','Final coverage','Unknown'],
              [(label,x,y-x,fraction(y,n),n-y) for label,x,y in [('USID',a,u),('Market',b,m),('State',d,s)]])
    if path.is_file():
        html+=f'<p>site_reference.csv supplied {nr:,} rows, including {empty:,} without a usable key and {dup:,} repeated rows after normalization. Ambiguous keys included {bc:,} of {nc:,} cells and {bs:,} of {ns:,} USIDs. In the study dates, {amb:,} source rows touched an ambiguous key and {conf:,} showed a disagreement between otherwise readable sources. These counts can overlap.</p>'
    else:
        html+='<p>No site_reference.csv was supplied. Only fields recorded on each GMLC row are available.</p>'
    if n and (not u or not m or not s):
        html+='<p class="note">For missing dimensions, provide site_reference.csv alongside the masters with SETUP_ECGI_DEC and/or USID plus the available MARKET and STATE. A cell-to-USID file also works. Verify the configured master columns.</p>'
    return html+'''<p class="small">Direct fields take precedence. Exact cell matches come next, then USID. Ambiguous lookup values and conflicting geographic pairs are withheld. Keys are trimmed, uppercased and compared as text, preserving leading zeros. Verify that the undated reference applies throughout the study. No geography is inferred from an ID prefix.</p></section>'''

def voice_data32(db):
    db.execute("""CREATE OR REPLACE TEMP TABLE v32_v AS
        WITH m AS (
            SELECT e.gid,e.period,e.t0::DATE dy,e.ps,e.ec,e.sbc,e.esroute,e.provider,
               CASE WHEN e.cell NOT IN ('0','-1') THEN e.cell END cell,
               a.site,a.market,a.state,g.node0 AS node,g.pool0 AS pool,
               e.term,e.flow,e.fb,e.rpt120,e.after_flow,
               coalesce(e.term='E911_SR',false) sr,
               sr AND e.flow='RNA' AND e.rpt120 hit,
               hit AND coalesce(e.after_flow='RNA',false) bad,
               CASE WHEN hit THEN e.dev END case_device
            FROM episodes e JOIN geo32 a USING(gid) JOIN g USING(gid)
            WHERE e.svc='VOLTE' AND e.flow IN ('Answered','RNA','Blocked','Dropped','Redirect')
        ) SELECT m.*,r.next_term FROM m
          LEFT JOIN (SELECT gid,next_term FROM returns
              WHERE flow='RNA' AND rpt120 AND term='E911_SR' AND svc='VOLTE') r USING(gid)""")
    n,t=rows(db,"""SELECT (SELECT count(*) FROM v32_v),
          (SELECT count(*) FROM episodes WHERE svc='VOLTE'
           AND flow IN ('Answered','RNA','Blocked','Dropped','Redirect'))""")[0]
    if n!=t: raise ValueError('The concentration join changed the number of eligible VoLTE episodes.')


# Simplified 2017 Census state boundaries, us-atlas 3.0.1 (https://github.com/topojson/us-atlas).
ATLAS_LICENSE = 'Copyright 2013-2019 Michael Bostock\n\nPermission to use, copy, modify, and/or distribute this software for any purpose\nwith or without fee is hereby granted, provided that the above copyright notice\nand this permission notice appear in all copies.\n\nTHE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES WITH\nREGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF MERCHANTABILITY AND\nFITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR ANY SPECIAL, DIRECT,\nINDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES WHATSOEVER RESULTING FROM LOSS\nOF USE, DATA OR PROFITS, WHETHER IN AN ACTION OF CONTRACT, NEGLIGENCE OR OTHER\nTORTIOUS ACTION, ARISING OUT OF OR IN CONNECTION WITH THE USE OR PERFORMANCE OF\nTHIS SOFTWARE.\n'
STATE_RINGS = {"IN":[[[-87.523,41.708],[-87.47,41.673],[-87.427,41.69],[-87.401,41.677],[-87.423,41.643],[-87.326,41.623],[-87.222,41.624],[-87.121,41.645],[-86.935,41.71],[-86.824,41.761],[-86.824,41.761],[-86.5,41.76],[-85.79,41.759],[-85.119,41.76],[-84.806,41.761],[-84.806,41.696],[-84.806,41.696],[-84.803,41.488],[-84.803,40.303],[-84.814,39.927],[-84.814,39.548],[-84.821,39.31],[-84.821,39.105],[-84.821,39.105],[-84.889,39.067],[-84.896,39.049],[-84.839,38.988],[-84.831,38.962],[-84.871,38.929],[-84.86,38.897],[-84.799,38.891],[-84.785,38.87],[-84.831,38.83],[-84.81,38.792],[-84.889,38.795],[-84.946,38.775],[-84.979,38.78],[-85.104,38.725],[-85.154,38.692],[-85.223,38.701],[-85.259,38.738],[-85.352,38.731],[-85.409,38.738],[-85.452,38.709],[-85.438,38.602],[-85.417,38.541],[-85.474,38.506],[-85.499,38.469],[-85.607,38.439],[-85.675,38.301],[-85.743,38.268],[-85.793,38.288],[-85.829,38.277],[-85.851,38.223],[-85.908,38.161],[-85.905,38.086],[-85.923,38.026],[-85.951,38.006],[-86.034,37.99],[-86.048,37.959],[-86.095,38.009],[-86.174,38.01],[-86.267,38.057],[-86.271,38.138],[-86.346,38.195],[-86.375,38.194],[-86.371,38.165],[-86.325,38.154],[-86.328,38.133],[-86.375,38.131],[-86.404,38.106],[-86.432,38.126],[-86.465,38.101],[-86.432,38.086],[-86.454,38.05],[-86.518,38.043],[-86.526,37.962],[-86.508,37.929],[-86.59,37.921],[-86.597,37.867],[-86.637,37.842],[-86.662,37.863],[-86.644,37.907],[-86.68,37.915],[-86.716,37.894],[-86.752,37.913],[-86.795,37.989],[-86.856,37.988],[-86.906,37.943],[-87.01,37.92],[-87.046,37.894],[-87.064,37.811],[-87.089,37.787],[-87.129,37.785],[-87.157,37.838],[-87.222,37.849],[-87.301,37.898],[-87.38,37.936],[-87.452,37.941],[-87.502,37.909],[-87.552,37.926],[-87.574,37.968],[-87.602,37.973],[-87.628,37.916],[-87.588,37.861],[-87.635,37.827],[-87.674,37.829],[-87.663,37.878],[-87.681,37.903],[-87.832,37.877],[-87.872,37.921],[-87.904,37.925],[-87.94,37.89],[-87.904,37.812],[-87.947,37.772],[-88.03,37.799],[-88.03,37.799],[-88.069,37.801],[-88.083,37.83],[-88.04,37.823],[-88.098,37.902],[-88.012,37.895],[-88.065,37.92],[-88.012,37.977],[-88.008,38.029],[-88.037,38.051],[-87.969,38.067],[-87.961,38.1],[-88.004,38.084],[-87.925,38.146],[-87.976,38.198],[-87.99,38.249],[-87.958,38.24],[-87.925,38.299],[-87.907,38.268],[-87.882,38.304],[-87.854,38.275],[-87.807,38.363],[-87.778,38.371],[-87.732,38.443],[-87.739,38.475],[-87.653,38.512],[-87.653,38.568],[-87.62,38.64],[-87.595,38.667],[-87.545,38.677],[-87.495,38.743],[-87.498,38.779],[-87.552,38.859],[-87.513,38.955],[-87.577,38.989],[-87.574,39.057],[-87.631,39.104],[-87.642,39.167],[-87.574,39.219],[-87.606,39.262],[-87.599,39.313],[-87.577,39.341],[-87.531,39.348],[-87.531,39.646],[-87.534,39.646],[-87.534,39.987],[-87.531,39.998],[-87.531,40.25],[-87.527,40.462],[-87.527,41.49],[-87.523,41.708]]],"MN":[[[-97.229,49.001],[-96.931,49.0],[-95.976,49.0],[-95.154,48.999],[-95.154,49.385],[-95.057,49.353],[-94.957,49.37],[-94.853,49.325],[-94.824,49.294],[-94.774,49.121],[-94.749,49.099],[-94.684,48.884],[-94.706,48.825],[-94.691,48.778],[-94.641,48.741],[-94.537,48.703],[-94.451,48.692],[-94.422,48.709],[-94.264,48.699],[-94.225,48.649],[-94.006,48.643],[-93.833,48.625],[-93.805,48.569],[-93.815,48.526],[-93.794,48.516],[-93.643,48.518],[-93.625,48.531],[-93.546,48.529],[-93.464,48.546],[-93.467,48.587],[-93.349,48.627],[-93.209,48.642],[-93.177,48.624],[-92.986,48.624],[-92.728,48.539],[-92.635,48.543],[-92.631,48.501],[-92.699,48.495],[-92.714,48.463],[-92.656,48.436],[-92.509,48.447],[-92.455,48.401],[-92.477,48.372],[-92.455,48.33],[-92.369,48.221],[-92.279,48.244],[-92.308,48.316],[-92.261,48.355],[-92.207,48.345],[-92.057,48.359],[-91.999,48.321],[-92.006,48.265],[-91.945,48.23],[-91.895,48.238],[-91.863,48.207],[-91.716,48.199],[-91.698,48.142],[-91.712,48.115],[-91.64,48.097],[-91.558,48.108],[-91.569,48.044],[-91.49,48.068],[-91.439,48.049],[-91.371,48.069],[-91.249,48.084],[-91.084,48.181],[-91.023,48.192],[-90.976,48.22],[-90.887,48.246],[-90.836,48.234],[-90.836,48.177],[-90.775,48.162],[-90.797,48.14],[-90.761,48.099],[-90.704,48.096],[-90.578,48.121],[-90.556,48.096],[-90.467,48.109],[-90.373,48.094],[-90.305,48.105],[-90.133,48.112],[-90.029,48.088],[-89.996,48.031],[-89.874,47.985],[-89.821,48.015],[-89.749,48.023],[-89.702,48.006],[-89.62,48.011],[-89.58,47.996],[-89.49,48.014],[-89.587,47.966],[-89.623,47.984],[-89.638,47.954],[-89.699,47.941],[-89.792,47.892],[-89.925,47.862],[-89.975,47.831],[-90.162,47.793],[-90.334,47.746],[-90.388,47.741],[-90.538,47.703],[-90.553,47.691],[-90.736,47.624],[-90.869,47.557],[-91.127,47.399],[-91.188,47.34],[-91.386,47.187],[-91.479,47.125],[-91.572,47.09],[-91.665,47.015],[-91.705,47.005],[-91.805,46.934],[-91.841,46.925],[-92.06,46.81],[-92.093,46.789],[-92.064,46.746],[-92.014,46.706],[-92.014,46.706],[-92.089,46.749],[-92.139,46.74],[-92.15,46.715],[-92.207,46.703],[-92.175,46.686],[-92.215,46.649],[-92.294,46.663],[-92.294,46.075],[-92.329,46.066],[-92.351,46.015],[-92.437,46.021],[-92.473,45.973],[-92.523,45.985],[-92.552,45.952],[-92.642,45.932],[-92.714,45.892],[-92.785,45.765],[-92.864,45.723],[-92.889,45.625],[-92.886,45.579],[-92.81,45.561],[-92.775,45.569],[-92.724,45.541],[-92.728,45.515],[-92.645,45.442],[-92.649,45.399],[-92.703,45.358],[-92.699,45.333],[-92.76,45.291],[-92.753,45.213],[-92.767,45.186],[-92.746,45.107],[-92.803,45.058],[-92.764,45.028],[-92.771,44.973],[-92.749,44.937],[-92.775,44.901],[-92.764,44.837],[-92.807,44.768],[-92.789,44.737],[-92.731,44.714],[-92.62,44.639],[-92.624,44.619],[-92.574,44.605],[-92.541,44.567],[-92.362,44.559],[-92.319,44.545],[-92.283,44.478],[-92.233,44.445],[-92.053,44.401],[-91.974,44.368],[-91.924,44.333],[-91.924,44.288],[-91.895,44.275],[-91.877,44.203],[-91.816,44.164],[-91.719,44.129],[-91.709,44.104],[-91.579,44.027],[-91.439,44.002],[-91.386,43.955],[-91.278,43.838],[-91.246,43.773],[-91.274,43.676],[-91.267,43.615],[-91.231,43.583],[-91.246,43.546],[-91.217,43.5],[-91.217,43.5],[-91.949,43.5],[-92.753,43.5],[-93.169,43.499],[-93.97,43.499],[-94.616,43.5],[-95.739,43.5],[-96.454,43.5],[-96.454,43.5],[-96.454,44.544],[-96.45,44.631],[-96.454,44.89],[-96.454,45.302],[-96.489,45.357],[-96.619,45.408],[-96.683,45.412],[-96.734,45.459],[-96.766,45.521],[-96.859,45.606],[-96.841,45.645],[-96.752,45.698],[-96.673,45.732],[-96.629,45.786],[-96.579,45.826],[-96.565,45.936],[-96.565,45.936],[-96.579,46.027],[-96.558,46.058],[-96.597,46.22],[-96.601,46.331],[-96.647,46.354],[-96.719,46.438],[-96.737,46.48],[-96.752,46.582],[-96.791,46.631],[-96.798,46.665],[-96.78,46.723],[-96.802,46.82],[-96.784,46.834],[-96.762,46.935],[-96.784,46.925],[-96.823,46.969],[-96.82,47.116],[-96.838,47.195],[-96.845,47.293],[-96.834,47.336],[-96.859,47.424],[-96.856,47.611],[-96.874,47.613],[-96.899,47.69],[-96.938,47.769],[-96.967,47.783],[-97.006,47.87],[-97.017,47.92],[-97.057,47.949],[-97.075,48.053],[-97.132,48.14],[-97.143,48.234],[-97.118,48.28],[-97.146,48.36],[-97.136,48.404],[-97.139,48.496],[-97.164,48.547],[-97.139,48.612],[-97.107,48.633],[-97.096,48.686],[-97.15,48.755],[-97.179,48.862],[-97.2,48.882],[-97.24,48.966],[-97.229,49.001]]],"MO":[[[-95.764,40.585],[-95.165,40.578],[-94.594,40.571],[-94.034,40.573],[-93.568,40.58],[-93.345,40.58],[-92.638,40.59],[-92.093,40.602],[-91.73,40.614],[-91.687,40.581],[-91.683,40.553],[-91.619,40.541],[-91.622,40.51],[-91.565,40.461],[-91.529,40.459],[-91.525,40.411],[-91.486,40.384],[-91.418,40.378],[-91.418,40.378],[-91.447,40.363],[-91.508,40.239],[-91.515,40.178],[-91.493,40.036],[-91.443,39.951],[-91.418,39.927],[-91.447,39.871],[-91.429,39.838],[-91.375,39.809],[-91.36,39.785],[-91.371,39.732],[-91.278,39.666],[-91.224,39.617],[-91.185,39.605],[-91.149,39.546],[-91.102,39.539],[-91.062,39.474],[-91.005,39.427],[-90.793,39.31],[-90.721,39.232],[-90.711,39.155],[-90.682,39.088],[-90.714,39.057],[-90.675,38.984],[-90.664,38.928],[-90.585,38.869],[-90.546,38.875],[-90.506,38.902],[-90.474,38.959],[-90.406,38.963],[-90.309,38.924],[-90.251,38.92],[-90.115,38.849],[-90.122,38.798],[-90.165,38.773],[-90.212,38.722],[-90.176,38.643],[-90.183,38.611],[-90.262,38.529],[-90.284,38.444],[-90.345,38.385],[-90.37,38.341],[-90.373,38.274],[-90.355,38.213],[-90.291,38.171],[-90.219,38.094],[-90.129,38.062],[-90.09,38.016],[-90.061,38.016],[-90.0,37.964],[-89.943,37.97],[-89.932,37.947],[-89.975,37.927],[-89.953,37.884],[-89.882,37.879],[-89.846,37.906],[-89.799,37.882],[-89.795,37.857],[-89.742,37.847],[-89.659,37.787],[-89.666,37.752],[-89.616,37.75],[-89.584,37.714],[-89.515,37.693],[-89.515,37.644],[-89.476,37.586],[-89.523,37.579],[-89.515,37.536],[-89.422,37.397],[-89.437,37.344],[-89.49,37.334],[-89.519,37.286],[-89.458,37.24],[-89.462,37.2],[-89.415,37.125],[-89.376,37.086],[-89.379,37.04],[-89.293,36.992],[-89.257,37.015],[-89.311,37.054],[-89.261,37.064],[-89.2,37.016],[-89.171,36.97],[-89.131,36.982],[-89.131,36.982],[-89.099,36.964],[-89.117,36.887],[-89.139,36.848],[-89.175,36.84],[-89.178,36.807],[-89.117,36.775],[-89.128,36.751],[-89.185,36.754],[-89.2,36.716],[-89.16,36.666],[-89.189,36.641],[-89.214,36.58],[-89.261,36.565],[-89.325,36.632],[-89.372,36.621],[-89.419,36.499],[-89.419,36.499],[-89.447,36.464],[-89.494,36.47],[-89.487,36.497],[-89.487,36.497],[-89.465,36.53],[-89.483,36.572],[-89.559,36.574],[-89.573,36.548],[-89.541,36.498],[-89.541,36.498],[-89.519,36.479],[-89.544,36.424],[-89.508,36.373],[-89.526,36.342],[-89.612,36.341],[-89.612,36.309],[-89.537,36.275],[-89.533,36.252],[-89.587,36.239],[-89.695,36.253],[-89.706,36.235],[-89.605,36.171],[-89.602,36.119],[-89.681,36.085],[-89.691,36.02],[-89.734,36.001],[-89.734,36.001],[-90.377,35.995],[-90.319,36.09],[-90.237,36.14],[-90.237,36.159],[-90.183,36.205],[-90.126,36.229],[-90.115,36.266],[-90.083,36.272],[-90.065,36.386],[-90.144,36.424],[-90.133,36.437],[-90.151,36.498],[-91.403,36.497],[-92.563,36.498],[-93.069,36.498],[-93.866,36.499],[-94.619,36.5],[-94.619,36.5],[-94.619,36.999],[-94.619,36.999],[-94.619,37.24],[-94.616,37.323],[-94.616,37.993],[-94.612,38.037],[-94.612,38.635],[-94.609,38.738],[-94.609,39.12],[-94.591,39.155],[-94.663,39.158],[-94.68,39.184],[-94.713,39.17],[-94.763,39.18],[-94.781,39.207],[-94.835,39.218],[-94.824,39.242],[-94.889,39.286],[-94.91,39.354],[-94.878,39.376],[-94.896,39.394],[-94.946,39.394],[-94.989,39.446],[-95.047,39.473],[-95.05,39.498],[-95.104,39.533],[-95.108,39.574],[-95.047,39.595],[-95.054,39.63],[-95.029,39.665],[-94.975,39.682],[-94.957,39.746],[-94.91,39.725],[-94.874,39.731],[-94.871,39.773],[-94.914,39.759],[-94.925,39.79],[-94.892,39.791],[-94.878,39.827],[-94.917,39.836],[-94.943,39.865],[-94.928,39.889],[-95.014,39.9],[-95.043,39.865],[-95.136,39.877],[-95.154,39.908],[-95.201,39.902],[-95.205,39.939],[-95.251,39.949],[-95.309,40.0],[-95.309,40.0],[-95.42,40.048],[-95.391,40.116],[-95.477,40.182],[-95.484,40.248],[-95.556,40.264],[-95.553,40.292],[-95.617,40.314],[-95.66,40.408],[-95.657,40.442],[-95.696,40.471],[-95.7,40.505],[-95.653,40.542],[-95.693,40.557],[-95.696,40.529],[-95.768,40.531],[-95.764,40.585]]],"IL":[[[-91.418,40.378],[-91.375,40.392],[-91.382,40.435],[-91.368,40.512],[-91.407,40.542],[-91.36,40.602],[-91.249,40.639],[-91.185,40.638],[-91.12,40.673],[-91.116,40.725],[-91.095,40.767],[-91.091,40.825],[-91.055,40.848],[-91.005,40.905],[-90.966,40.921],[-90.944,41.012],[-90.948,41.096],[-90.994,41.161],[-91.041,41.166],[-91.113,41.239],[-91.073,41.305],[-91.066,41.369],[-91.045,41.416],[-90.976,41.434],[-90.93,41.421],[-90.847,41.456],[-90.736,41.45],[-90.65,41.465],[-90.592,41.513],[-90.556,41.524],[-90.463,41.523],[-90.398,41.572],[-90.341,41.59],[-90.345,41.647],[-90.312,41.698],[-90.312,41.742],[-90.28,41.767],[-90.18,41.809],[-90.183,41.845],[-90.154,41.907],[-90.165,41.956],[-90.14,42.009],[-90.165,42.041],[-90.162,42.117],[-90.208,42.152],[-90.377,42.215],[-90.431,42.279],[-90.42,42.33],[-90.477,42.384],[-90.556,42.416],[-90.564,42.438],[-90.643,42.468],[-90.643,42.509],[-90.643,42.509],[-90.481,42.507],[-89.666,42.505],[-89.483,42.501],[-88.787,42.492],[-88.64,42.495],[-88.094,42.496],[-87.8,42.492],[-87.8,42.492],[-87.807,42.385],[-87.836,42.302],[-87.8,42.208],[-87.724,42.108],[-87.681,42.076],[-87.671,42.029],[-87.624,41.91],[-87.61,41.846],[-87.559,41.766],[-87.531,41.749],[-87.523,41.708],[-87.523,41.708],[-87.527,41.49],[-87.527,40.462],[-87.531,40.25],[-87.531,39.998],[-87.534,39.987],[-87.534,39.646],[-87.531,39.646],[-87.531,39.348],[-87.577,39.341],[-87.599,39.313],[-87.606,39.262],[-87.574,39.219],[-87.642,39.167],[-87.631,39.104],[-87.574,39.057],[-87.577,38.989],[-87.513,38.955],[-87.552,38.859],[-87.498,38.779],[-87.495,38.743],[-87.545,38.677],[-87.595,38.667],[-87.62,38.64],[-87.653,38.568],[-87.653,38.512],[-87.739,38.475],[-87.732,38.443],[-87.778,38.371],[-87.807,38.363],[-87.854,38.275],[-87.882,38.304],[-87.907,38.268],[-87.925,38.299],[-87.958,38.24],[-87.99,38.249],[-87.976,38.198],[-87.925,38.146],[-88.004,38.084],[-87.961,38.1],[-87.969,38.067],[-88.037,38.051],[-88.008,38.029],[-88.012,37.977],[-88.065,37.92],[-88.012,37.895],[-88.098,37.902],[-88.04,37.823],[-88.083,37.83],[-88.069,37.801],[-88.03,37.799],[-88.03,37.799],[-88.058,37.743],[-88.119,37.713],[-88.159,37.665],[-88.134,37.574],[-88.062,37.516],[-88.083,37.473],[-88.256,37.457],[-88.299,37.447],[-88.363,37.403],[-88.414,37.425],[-88.478,37.387],[-88.485,37.34],[-88.518,37.284],[-88.51,37.262],[-88.449,37.207],[-88.424,37.15],[-88.46,37.074],[-88.514,37.065],[-88.561,37.076],[-88.629,37.121],[-88.755,37.155],[-88.805,37.189],[-88.916,37.225],[-88.984,37.229],[-89.031,37.211],[-89.078,37.175],[-89.11,37.119],[-89.167,37.074],[-89.182,37.027],[-89.131,36.982],[-89.131,36.982],[-89.171,36.97],[-89.2,37.016],[-89.261,37.064],[-89.311,37.054],[-89.257,37.015],[-89.293,36.992],[-89.379,37.04],[-89.376,37.086],[-89.415,37.125],[-89.462,37.2],[-89.458,37.24],[-89.519,37.286],[-89.49,37.334],[-89.437,37.344],[-89.422,37.397],[-89.515,37.536],[-89.523,37.579],[-89.476,37.586],[-89.515,37.644],[-89.515,37.693],[-89.584,37.714],[-89.616,37.75],[-89.666,37.752],[-89.659,37.787],[-89.742,37.847],[-89.795,37.857],[-89.799,37.882],[-89.846,37.906],[-89.882,37.879],[-89.953,37.884],[-89.975,37.927],[-89.932,37.947],[-89.943,37.97],[-90.0,37.964],[-90.061,38.016],[-90.09,38.016],[-90.129,38.062],[-90.219,38.094],[-90.291,38.171],[-90.355,38.213],[-90.373,38.274],[-90.37,38.341],[-90.345,38.385],[-90.284,38.444],[-90.262,38.529],[-90.183,38.611],[-90.176,38.643],[-90.212,38.722],[-90.165,38.773],[-90.122,38.798],[-90.115,38.849],[-90.251,38.92],[-90.309,38.924],[-90.406,38.963],[-90.474,38.959],[-90.506,38.902],[-90.546,38.875],[-90.585,38.869],[-90.664,38.928],[-90.675,38.984],[-90.714,39.057],[-90.682,39.088],[-90.711,39.155],[-90.721,39.232],[-90.793,39.31],[-91.005,39.427],[-91.062,39.474],[-91.102,39.539],[-91.149,39.546],[-91.185,39.605],[-91.224,39.617],[-91.278,39.666],[-91.371,39.732],[-91.36,39.785],[-91.375,39.809],[-91.429,39.838],[-91.447,39.871],[-91.418,39.927],[-91.443,39.951],[-91.493,40.036],[-91.515,40.178],[-91.508,40.239],[-91.447,40.363],[-91.418,40.378]]],"CA":[[[-118.603,33.478],[-118.546,33.474],[-118.445,33.429],[-118.37,33.41],[-118.366,33.388],[-118.309,33.336],[-118.327,33.299],[-118.373,33.32],[-118.467,33.326],[-118.488,33.356],[-118.488,33.42],[-118.56,33.434],[-118.603,33.478]],[[-118.607,33.031],[-118.574,33.034],[-118.495,32.934],[-118.352,32.822],[-118.388,32.825],[-118.427,32.807],[-118.488,32.844],[-118.535,32.906],[-118.585,33.008],[-118.607,33.031]],[[-119.432,34.029],[-119.404,34.014],[-119.364,34.026],[-119.364,34.001],[-119.425,33.997],[-119.457,34.015],[-119.432,34.029]],[[-119.579,33.279],[-119.529,33.285],[-119.457,33.255],[-119.429,33.228],[-119.475,33.215],[-119.547,33.234],[-119.579,33.279]],[[-119.92,34.077],[-119.856,34.071],[-119.809,34.052],[-119.755,34.056],[-119.687,34.02],[-119.619,34.016],[-119.594,34.05],[-119.522,34.032],[-119.561,33.995],[-119.662,33.986],[-119.723,33.959],[-119.874,33.98],[-119.877,34.032],[-119.92,34.077]],[[-120.247,34.002],[-120.168,34.008],[-120.136,34.026],[-120.089,34.02],[-120.042,34.036],[-120.042,33.995],[-119.978,33.983],[-119.974,33.942],[-120.121,33.896],[-120.179,33.928],[-120.247,34.002]],[[-120.448,34.038],[-120.391,34.052],[-120.369,34.076],[-120.348,34.046],[-120.301,34.024],[-120.376,34.019],[-120.448,34.038]],[[-124.213,41.998],[-123.657,41.995],[-123.625,42.0],[-123.348,41.999],[-123.147,42.01],[-123.047,42.003],[-122.634,42.005],[-122.501,42.009],[-122.16,42.008],[-121.999,42.004],[-121.446,41.997],[-121.037,41.993],[-120.33,41.993],[-119.999,41.995],[-119.999,41.995],[-119.999,41.994],[-119.999,41.994],[-119.999,40.75],[-119.996,40.721],[-119.996,40.072],[-119.999,39.734],[-120.003,39.723],[-120.003,39.33],[-120.007,39.225],[-119.999,39.0],[-119.906,38.933],[-119.493,38.65],[-119.084,38.361],[-118.858,38.205],[-118.503,37.949],[-118.054,37.625],[-117.831,37.465],[-117.376,37.127],[-116.252,36.277],[-115.412,35.625],[-115.161,35.424],[-114.633,35.001],[-114.633,35.001],[-114.637,34.875],[-114.58,34.826],[-114.554,34.767],[-114.472,34.713],[-114.379,34.507],[-114.386,34.458],[-114.339,34.452],[-114.228,34.366],[-114.178,34.349],[-114.138,34.303],[-114.134,34.261],[-114.224,34.205],[-114.228,34.189],[-114.289,34.171],[-114.325,34.136],[-114.407,34.111],[-114.436,34.087],[-114.436,34.028],[-114.536,33.928],[-114.511,33.911],[-114.504,33.864],[-114.526,33.859],[-114.529,33.815],[-114.504,33.76],[-114.497,33.697],[-114.526,33.686],[-114.54,33.592],[-114.526,33.552],[-114.558,33.532],[-114.658,33.413],[-114.727,33.405],[-114.698,33.362],[-114.73,33.306],[-114.676,33.27],[-114.684,33.148],[-114.709,33.091],[-114.658,33.032],[-114.648,33.047],[-114.601,33.026],[-114.576,33.037],[-114.519,33.03],[-114.465,32.913],[-114.468,32.845],[-114.533,32.791],[-114.526,32.757],[-114.615,32.734],[-114.702,32.746],[-114.72,32.719],[-114.72,32.719],[-116.213,32.611],[-117.124,32.534],[-117.135,32.618],[-117.167,32.672],[-117.196,32.689],[-117.246,32.669],[-117.257,32.726],[-117.254,32.787],[-117.282,32.822],[-117.25,32.874],[-117.282,33.013],[-117.329,33.122],[-117.361,33.168],[-117.505,33.334],[-117.595,33.386],[-117.63,33.43],[-117.684,33.462],[-117.717,33.46],[-117.785,33.542],[-117.878,33.593],[-117.928,33.605],[-118.0,33.654],[-118.09,33.73],[-118.176,33.764],[-118.183,33.723],[-118.259,33.703],[-118.323,33.715],[-118.359,33.737],[-118.413,33.742],[-118.427,33.775],[-118.395,33.804],[-118.391,33.841],[-118.442,33.941],[-118.481,33.995],[-118.542,34.038],[-118.668,34.039],[-118.747,34.032],[-118.804,34.002],[-118.854,34.034],[-118.955,34.048],[-119.088,34.099],[-119.131,34.1],[-119.217,34.146],[-119.278,34.267],[-119.314,34.276],[-119.375,34.321],[-119.389,34.318],[-119.461,34.374],[-119.536,34.396],[-119.558,34.413],[-119.673,34.416],[-119.73,34.396],[-119.795,34.417],[-119.874,34.409],[-120.007,34.46],[-120.089,34.46],[-120.143,34.473],[-120.301,34.467],[-120.473,34.448],[-120.477,34.475],[-120.523,34.532],[-120.581,34.557],[-120.624,34.554],[-120.645,34.581],[-120.599,34.704],[-120.638,34.756],[-120.61,34.858],[-120.671,34.904],[-120.638,35.003],[-120.635,35.123],[-120.699,35.172],[-120.75,35.178],[-120.76,35.16],[-120.857,35.207],[-120.897,35.248],[-120.861,35.361],[-120.868,35.403],[-120.907,35.449],[-121.004,35.461],[-121.101,35.549],[-121.166,35.635],[-121.252,35.657],[-121.313,35.714],[-121.331,35.783],[-121.388,35.824],[-121.414,35.855],[-121.464,35.885],[-121.485,35.97],[-121.503,36.001],[-121.575,36.025],[-121.629,36.115],[-121.719,36.196],[-121.837,36.251],[-121.877,36.289],[-121.905,36.358],[-121.902,36.394],[-121.941,36.481],[-121.934,36.56],[-121.973,36.574],[-121.938,36.637],[-121.873,36.604],[-121.841,36.63],[-121.816,36.683],[-121.787,36.804],[-121.862,36.932],[-121.905,36.969],[-121.941,36.978],[-121.973,36.954],[-122.106,36.956],[-122.207,37.014],[-122.286,37.102],[-122.336,37.117],[-122.343,37.144],[-122.404,37.195],[-122.419,37.249],[-122.401,37.36],[-122.444,37.436],[-122.451,37.481],[-122.494,37.493],[-122.515,37.521],[-122.519,37.576],[-122.501,37.599],[-122.494,37.665],[-122.515,37.781],[-122.465,37.805],[-122.408,37.811],[-122.386,37.791],[-122.361,37.715],[-122.393,37.707],[-122.354,37.616],[-122.361,37.592],[-122.264,37.573],[-122.167,37.504],[-122.139,37.508],[-122.088,37.454],[-122.045,37.457],[-122.067,37.491],[-122.11,37.507],[-122.146,37.582],[-122.171,37.676],[-122.246,37.722],[-122.253,37.762],[-122.332,37.784],[-122.3,37.848],[-122.325,37.906],[-122.379,37.905],[-122.429,37.963],[-122.401,37.956],[-122.368,37.978],[-122.368,38.012],[-122.3,38.011],[-122.264,38.044],[-122.3,38.105],[-122.393,38.143],[-122.44,38.117],[-122.49,38.112],[-122.483,38.072],[-122.501,38.032],[-122.447,37.988],[-122.49,37.967],[-122.505,37.929],[-122.436,37.881],[-122.462,37.869],[-122.501,37.894],[-122.476,37.833],[-122.53,37.819],[-122.562,37.852],[-122.655,37.904],[-122.702,37.894],[-122.785,37.951],[-122.821,37.997],[-122.882,38.025],[-122.939,38.032],[-123.011,38.004],[-122.961,38.113],[-122.95,38.154],[-122.993,38.233],[-122.968,38.25],[-123.025,38.311],[-123.065,38.302],[-123.068,38.36],[-123.129,38.451],[-123.201,38.494],[-123.251,38.511],[-123.33,38.566],[-123.463,38.717],[-123.513,38.742],[-123.542,38.777],[-123.653,38.854],[-123.739,38.954],[-123.689,39.021],[-123.693,39.057],[-123.743,39.165],[-123.8,39.271],[-123.826,39.361],[-123.815,39.446],[-123.768,39.56],[-123.786,39.604],[-123.786,39.66],[-123.836,39.739],[-123.851,39.832],[-123.908,39.863],[-123.93,39.91],[-124.055,40.024],[-124.08,40.03],[-124.08,40.066],[-124.109,40.103],[-124.188,40.131],[-124.364,40.261],[-124.35,40.315],[-124.364,40.375],[-124.411,40.438],[-124.378,40.523],[-124.328,40.616],[-124.177,40.844],[-124.138,40.926],[-124.113,41.028],[-124.156,41.06],[-124.159,41.143],[-124.145,41.145],[-124.106,41.23],[-124.062,41.439],[-124.08,41.547],[-124.134,41.657],[-124.163,41.74],[-124.195,41.736],[-124.256,41.783],[-124.22,41.846],[-124.202,41.941],[-124.213,41.998]]],"IA":[[[-96.454,43.5],[-95.739,43.5],[-94.616,43.5],[-93.97,43.499],[-93.169,43.499],[-92.753,43.5],[-91.949,43.5],[-91.217,43.5],[-91.217,43.5],[-91.235,43.455],[-91.199,43.413],[-91.202,43.349],[-91.106,43.314],[-91.059,43.248],[-91.123,43.197],[-91.145,43.152],[-91.177,43.132],[-91.174,43.039],[-91.145,42.963],[-91.145,42.905],[-91.102,42.883],[-91.055,42.738],[-90.937,42.683],[-90.768,42.651],[-90.707,42.634],[-90.643,42.541],[-90.643,42.509],[-90.643,42.509],[-90.643,42.468],[-90.564,42.438],[-90.556,42.416],[-90.477,42.384],[-90.42,42.33],[-90.431,42.279],[-90.377,42.215],[-90.208,42.152],[-90.162,42.117],[-90.165,42.041],[-90.14,42.009],[-90.165,41.956],[-90.154,41.907],[-90.183,41.845],[-90.18,41.809],[-90.28,41.767],[-90.312,41.742],[-90.312,41.698],[-90.345,41.647],[-90.341,41.59],[-90.398,41.572],[-90.463,41.523],[-90.556,41.524],[-90.592,41.513],[-90.65,41.465],[-90.736,41.45],[-90.847,41.456],[-90.93,41.421],[-90.976,41.434],[-91.045,41.416],[-91.066,41.369],[-91.073,41.305],[-91.113,41.239],[-91.041,41.166],[-90.994,41.161],[-90.948,41.096],[-90.944,41.012],[-90.966,40.921],[-91.005,40.905],[-91.055,40.848],[-91.091,40.825],[-91.095,40.767],[-91.116,40.725],[-91.12,40.673],[-91.185,40.638],[-91.249,40.639],[-91.36,40.602],[-91.407,40.542],[-91.368,40.512],[-91.382,40.435],[-91.375,40.392],[-91.418,40.378],[-91.418,40.378],[-91.486,40.384],[-91.525,40.411],[-91.529,40.459],[-91.565,40.461],[-91.622,40.51],[-91.619,40.541],[-91.683,40.553],[-91.687,40.581],[-91.73,40.614],[-92.093,40.602],[-92.638,40.59],[-93.345,40.58],[-93.568,40.58],[-94.034,40.573],[-94.594,40.571],[-95.165,40.578],[-95.764,40.585],[-95.764,40.585],[-95.75,40.609],[-95.786,40.657],[-95.833,40.671],[-95.886,40.721],[-95.879,40.753],[-95.833,40.783],[-95.847,40.854],[-95.811,40.898],[-95.836,40.921],[-95.829,40.978],[-95.861,40.995],[-95.858,41.031],[-95.883,41.057],[-95.865,41.08],[-95.883,41.16],[-95.84,41.175],[-95.926,41.195],[-95.912,41.227],[-95.93,41.281],[-95.883,41.316],[-95.955,41.34],[-95.93,41.365],[-95.933,41.464],[-96.005,41.473],[-95.998,41.539],[-96.03,41.54],[-96.037,41.508],[-96.091,41.532],[-96.08,41.58],[-96.12,41.614],[-96.095,41.647],[-96.123,41.682],[-96.084,41.698],[-96.105,41.744],[-96.077,41.761],[-96.066,41.801],[-96.109,41.821],[-96.113,41.853],[-96.163,41.906],[-96.141,41.915],[-96.131,41.972],[-96.188,41.977],[-96.184,42.003],[-96.238,42.012],[-96.22,42.026],[-96.274,42.047],[-96.271,42.119],[-96.35,42.167],[-96.36,42.208],[-96.324,42.23],[-96.375,42.318],[-96.414,42.343],[-96.414,42.408],[-96.382,42.446],[-96.396,42.484],[-96.446,42.491],[-96.446,42.491],[-96.493,42.517],[-96.479,42.556],[-96.515,42.631],[-96.576,42.682],[-96.629,42.705],[-96.633,42.771],[-96.594,42.793],[-96.583,42.838],[-96.543,42.852],[-96.543,42.92],[-96.5,42.96],[-96.522,42.978],[-96.493,43.002],[-96.511,43.05],[-96.461,43.064],[-96.436,43.12],[-96.468,43.15],[-96.475,43.222],[-96.561,43.224],[-96.551,43.251],[-96.579,43.296],[-96.529,43.3],[-96.525,43.394],[-96.604,43.449],[-96.579,43.481],[-96.597,43.5],[-96.454,43.5]]],"MI":[[[-84.652,45.863],[-84.623,45.877],[-84.591,45.826],[-84.358,45.771],[-84.419,45.722],[-84.501,45.737],[-84.551,45.79],[-84.652,45.863]],[[-85.628,45.598],[-85.603,45.639],[-85.592,45.698],[-85.571,45.711],[-85.567,45.76],[-85.503,45.754],[-85.506,45.681],[-85.492,45.61],[-85.56,45.572],[-85.628,45.598]],[[-86.066,45.14],[-86.045,45.16],[-85.976,45.138],[-85.998,45.056],[-86.059,45.101],[-86.066,45.14]],[[-86.691,45.617],[-86.619,45.562],[-86.648,45.543],[-86.662,45.574],[-86.712,45.611],[-86.691,45.617]],[[-86.824,41.761],[-86.716,41.819],[-86.619,41.894],[-86.486,42.118],[-86.364,42.243],[-86.296,42.358],[-86.26,42.443],[-86.224,42.595],[-86.228,42.645],[-86.206,42.719],[-86.21,42.859],[-86.231,43.016],[-86.271,43.119],[-86.396,43.316],[-86.436,43.397],[-86.479,43.516],[-86.54,43.618],[-86.54,43.659],[-86.461,43.747],[-86.436,43.79],[-86.432,43.856],[-86.465,43.971],[-86.515,44.048],[-86.5,44.076],[-86.429,44.12],[-86.343,44.249],[-86.267,44.345],[-86.253,44.452],[-86.221,44.567],[-86.26,44.663],[-86.256,44.692],[-86.16,44.729],[-86.088,44.741],[-86.066,44.821],[-86.073,44.885],[-86.037,44.916],[-85.991,44.9],[-85.933,44.969],[-85.869,44.939],[-85.808,44.95],[-85.779,44.978],[-85.747,45.052],[-85.711,45.065],[-85.657,45.146],[-85.618,45.186],[-85.585,45.18],[-85.542,45.211],[-85.531,45.177],[-85.6,45.15],[-85.61,45.113],[-85.567,45.044],[-85.65,44.974],[-85.603,44.991],[-85.603,44.927],[-85.625,44.921],[-85.653,44.849],[-85.628,44.767],[-85.6,44.766],[-85.531,44.89],[-85.521,44.974],[-85.474,44.991],[-85.503,44.856],[-85.556,44.818],[-85.578,44.76],[-85.528,44.748],[-85.499,44.804],[-85.474,44.815],[-85.395,44.931],[-85.377,44.998],[-85.381,45.046],[-85.366,45.117],[-85.388,45.19],[-85.37,45.271],[-85.309,45.313],[-85.273,45.315],[-85.208,45.357],[-85.144,45.37],[-85.054,45.364],[-84.961,45.376],[-84.918,45.393],[-84.921,45.422],[-85.04,45.436],[-85.09,45.477],[-85.119,45.575],[-85.061,45.639],[-85.015,45.651],[-84.943,45.71],[-84.95,45.737],[-85.015,45.76],[-84.799,45.747],[-84.774,45.79],[-84.555,45.702],[-84.462,45.652],[-84.415,45.669],[-84.376,45.656],[-84.329,45.664],[-84.214,45.635],[-84.128,45.562],[-84.117,45.513],[-84.056,45.49],[-83.938,45.493],[-83.909,45.485],[-83.805,45.419],[-83.722,45.413],[-83.6,45.352],[-83.496,45.357],[-83.421,45.29],[-83.381,45.269],[-83.414,45.246],[-83.36,45.163],[-83.32,45.137],[-83.27,45.023],[-83.342,45.041],[-83.399,45.07],[-83.453,45.035],[-83.439,44.941],[-83.396,44.903],[-83.32,44.881],[-83.302,44.83],[-83.299,44.746],[-83.274,44.714],[-83.288,44.653],[-83.317,44.595],[-83.31,44.54],[-83.328,44.444],[-83.331,44.34],[-83.374,44.327],[-83.424,44.272],[-83.511,44.274],[-83.539,44.248],[-83.568,44.156],[-83.582,44.057],[-83.651,44.053],[-83.679,44.036],[-83.679,43.994],[-83.83,43.989],[-83.877,43.959],[-83.909,43.894],[-83.927,43.787],[-83.956,43.751],[-83.909,43.673],[-83.852,43.645],[-83.819,43.674],[-83.801,43.641],[-83.73,43.623],[-83.683,43.59],[-83.647,43.604],[-83.546,43.707],[-83.496,43.707],[-83.471,43.729],[-83.496,43.772],[-83.464,43.81],[-83.432,43.885],[-83.417,43.842],[-83.349,43.869],[-83.331,43.894],[-83.407,43.92],[-83.32,43.918],[-83.281,43.938],[-83.263,43.973],[-83.18,43.982],[-83.058,44.006],[-83.026,44.045],[-82.915,44.071],[-82.875,44.045],[-82.793,44.023],[-82.739,43.99],[-82.678,43.884],[-82.642,43.852],[-82.617,43.769],[-82.599,43.59],[-82.538,43.437],[-82.524,43.225],[-82.488,43.102],[-82.423,43.008],[-82.416,42.967],[-82.455,42.927],[-82.48,42.803],[-82.466,42.762],[-82.509,42.665],[-82.524,42.608],[-82.588,42.551],[-82.642,42.554],[-82.685,42.518],[-82.681,42.575],[-82.714,42.598],[-82.678,42.612],[-82.624,42.665],[-82.674,42.687],[-82.728,42.683],[-82.796,42.654],[-82.821,42.626],[-82.789,42.603],[-82.782,42.565],[-82.836,42.568],[-82.875,42.523],[-82.872,42.451],[-82.897,42.385],[-82.958,42.34],[-83.066,42.318],[-83.13,42.235],[-83.123,42.126],[-83.134,42.088],[-83.188,42.066],[-83.191,42.006],[-83.249,41.973],[-83.27,41.939],[-83.317,41.936],[-83.342,41.88],[-83.381,41.87],[-83.442,41.809],[-83.424,41.741],[-83.453,41.733],[-83.453,41.733],[-83.762,41.724],[-84.361,41.706],[-84.806,41.696],[-84.806,41.696],[-84.806,41.761],[-85.119,41.76],[-85.79,41.759],[-86.5,41.76],[-86.824,41.761]],[[-89.253,47.876],[-89.178,47.935],[-88.837,48.057],[-88.812,48.055],[-88.658,48.139],[-88.546,48.175],[-88.525,48.166],[-88.424,48.191],[-88.428,48.167],[-88.471,48.153],[-88.579,48.084],[-88.579,48.058],[-88.668,48.011],[-88.851,47.966],[-89.002,47.909],[-88.995,47.892],[-88.912,47.892],[-89.124,47.829],[-89.189,47.832],[-89.253,47.876]],[[-90.416,46.566],[-90.348,46.6],[-90.305,46.603],[-90.165,46.645],[-90.029,46.674],[-89.917,46.741],[-89.849,46.795],[-89.792,46.819],[-89.673,46.833],[-89.62,46.819],[-89.515,46.842],[-89.437,46.839],[-89.25,46.904],[-89.142,46.984],[-89.063,46.989],[-88.959,47.009],[-88.923,47.042],[-88.905,47.086],[-88.816,47.142],[-88.765,47.155],[-88.658,47.226],[-88.575,47.246],[-88.5,47.294],[-88.46,47.34],[-88.388,47.385],[-88.18,47.458],[-87.979,47.479],[-87.8,47.473],[-87.717,47.44],[-87.714,47.401],[-87.753,47.405],[-87.814,47.385],[-87.882,47.396],[-87.958,47.387],[-87.94,47.347],[-88.055,47.298],[-88.162,47.216],[-88.231,47.199],[-88.248,47.136],[-88.274,47.143],[-88.299,47.099],[-88.349,47.076],[-88.367,47.019],[-88.41,46.978],[-88.442,46.972],[-88.485,46.832],[-88.464,46.787],[-88.496,46.757],[-88.457,46.759],[-88.385,46.834],[-88.374,46.872],[-88.349,46.861],[-88.245,46.929],[-88.144,46.966],[-88.187,46.919],[-88.231,46.899],[-88.284,46.832],[-88.177,46.905],[-88.083,46.92],[-88.033,46.909],[-87.9,46.91],[-87.846,46.884],[-87.818,46.891],[-87.757,46.861],[-87.728,46.827],[-87.674,46.837],[-87.595,46.783],[-87.584,46.73],[-87.523,46.688],[-87.502,46.648],[-87.452,46.606],[-87.383,46.593],[-87.391,46.525],[-87.351,46.501],[-87.258,46.488],[-87.107,46.497],[-87.017,46.533],[-86.978,46.527],[-86.928,46.465],[-86.885,46.442],[-86.816,46.438],[-86.788,46.478],[-86.73,46.472],[-86.698,46.439],[-86.684,46.498],[-86.709,46.544],[-86.651,46.561],[-86.626,46.533],[-86.648,46.485],[-86.587,46.463],[-86.493,46.525],[-86.35,46.578],[-86.138,46.673],[-86.098,46.655],[-85.88,46.691],[-85.714,46.677],[-85.589,46.674],[-85.481,46.68],[-85.259,46.753],[-85.172,46.764],[-85.065,46.758],[-84.95,46.77],[-85.029,46.698],[-85.036,46.582],[-85.029,46.543],[-85.058,46.527],[-85.025,46.483],[-84.968,46.476],[-84.936,46.49],[-84.914,46.467],[-84.86,46.47],[-84.799,46.446],[-84.677,46.488],[-84.63,46.485],[-84.591,46.445],[-84.595,46.415],[-84.505,46.439],[-84.48,46.433],[-84.444,46.489],[-84.376,46.509],[-84.293,46.493],[-84.254,46.501],[-84.225,46.534],[-84.128,46.53],[-84.11,46.504],[-84.146,46.418],[-84.121,46.315],[-84.117,46.234],[-84.221,46.232],[-84.25,46.176],[-84.196,46.166],[-84.178,46.184],[-84.124,46.18],[-84.096,46.148],[-84.027,46.131],[-84.074,46.097],[-83.988,46.033],[-83.945,46.032],[-83.873,45.993],[-83.844,46.026],[-83.794,45.996],[-83.765,46.018],[-83.823,46.104],[-83.773,46.091],[-83.625,46.102],[-83.582,46.089],[-83.532,46.011],[-83.475,45.985],[-83.511,45.93],[-83.561,45.912],[-83.658,45.946],[-83.769,45.932],[-83.88,45.968],[-83.92,45.958],[-84.017,45.959],[-84.114,45.979],[-84.329,45.956],[-84.376,45.932],[-84.508,45.991],[-84.562,46.033],[-84.609,46.027],[-84.656,46.052],[-84.691,46.017],[-84.684,45.973],[-84.738,45.946],[-84.735,45.907],[-84.702,45.853],[-84.745,45.836],[-84.831,45.872],[-84.842,45.899],[-84.918,45.93],[-84.936,45.956],[-85.015,46.011],[-85.151,46.051],[-85.198,46.045],[-85.316,46.087],[-85.381,46.082],[-85.427,46.102],[-85.445,46.085],[-85.513,46.094],[-85.603,46.03],[-85.664,45.967],[-85.696,45.96],[-85.811,45.98],[-85.894,45.967],[-85.923,45.948],[-85.915,45.919],[-85.998,45.951],[-86.073,45.966],[-86.16,45.954],[-86.195,45.963],[-86.278,45.942],[-86.325,45.906],[-86.332,45.852],[-86.364,45.79],[-86.414,45.794],[-86.439,45.76],[-86.518,45.747],[-86.54,45.708],[-86.587,45.705],[-86.587,45.667],[-86.63,45.659],[-86.615,45.607],[-86.687,45.634],[-86.719,45.668],[-86.676,45.692],[-86.673,45.721],[-86.633,45.747],[-86.63,45.782],[-86.583,45.778],[-86.529,45.853],[-86.54,45.89],[-86.583,45.899],[-86.648,45.834],[-86.784,45.855],[-86.773,45.811],[-86.82,45.771],[-86.838,45.723],[-86.946,45.696],[-86.964,45.673],[-86.985,45.706],[-86.974,45.753],[-86.989,45.811],[-87.017,45.838],[-87.053,45.822],[-87.071,45.719],[-87.06,45.709],[-87.172,45.662],[-87.265,45.551],[-87.326,45.425],[-87.394,45.369],[-87.466,45.273],[-87.613,45.124],[-87.592,45.095],[-87.592,45.095],[-87.66,45.107],[-87.689,45.148],[-87.735,45.172],[-87.742,45.197],[-87.689,45.298],[-87.649,45.339],[-87.656,45.369],[-87.696,45.39],[-87.753,45.35],[-87.85,45.341],[-87.85,45.341],[-87.85,45.341],[-87.85,45.341],[-87.875,45.381],[-87.85,45.402],[-87.861,45.435],[-87.814,45.464],[-87.793,45.498],[-87.803,45.539],[-87.775,45.598],[-87.825,45.662],[-87.782,45.674],[-87.811,45.711],[-87.857,45.727],[-87.879,45.755],[-87.965,45.759],[-87.997,45.796],[-88.073,45.78],[-88.137,45.819],[-88.076,45.863],[-88.101,45.881],[-88.101,45.922],[-88.245,45.963],[-88.295,45.951],[-88.381,45.991],[-88.424,45.979],[-88.5,45.997],[-88.507,46.018],[-88.604,46.016],[-88.615,45.989],[-88.665,45.989],[-88.679,46.014],[-88.74,46.027],[-88.783,46.016],[-89.092,46.138],[-90.122,46.337],[-90.118,46.36],[-90.219,46.503],[-90.316,46.517],[-90.352,46.538],[-90.352,46.538],[-90.352,46.538],[-90.352,46.538],[-90.395,46.533],[-90.416,46.566]]],"OH":[[[-82.843,41.647],[-82.821,41.724],[-82.782,41.694],[-82.793,41.664],[-82.843,41.628],[-82.843,41.647]],[[-84.806,41.696],[-84.361,41.706],[-83.762,41.724],[-83.453,41.733],[-83.453,41.733],[-83.45,41.711],[-83.374,41.687],[-83.328,41.701],[-83.195,41.631],[-83.105,41.614],[-83.066,41.596],[-83.001,41.539],[-82.933,41.514],[-82.868,41.534],[-82.861,41.577],[-82.836,41.588],[-82.786,41.541],[-82.717,41.542],[-82.721,41.511],[-82.617,41.428],[-82.559,41.4],[-82.48,41.382],[-82.333,41.431],[-82.254,41.434],[-82.193,41.464],[-82.01,41.516],[-81.877,41.483],[-81.809,41.496],[-81.737,41.488],[-81.633,41.541],[-81.529,41.614],[-81.501,41.623],[-81.443,41.673],[-81.285,41.761],[-81.249,41.761],[-81.009,41.854],[-80.901,41.869],[-80.815,41.898],[-80.582,41.957],[-80.521,41.978],[-80.521,41.978],[-80.521,40.639],[-80.521,40.639],[-80.585,40.615],[-80.636,40.616],[-80.668,40.573],[-80.628,40.536],[-80.596,40.463],[-80.61,40.402],[-80.6,40.321],[-80.618,40.265],[-80.654,40.245],[-80.671,40.193],[-80.707,40.152],[-80.707,40.102],[-80.74,40.076],[-80.74,39.971],[-80.765,39.954],[-80.758,39.909],[-80.804,39.919],[-80.79,39.867],[-80.826,39.847],[-80.826,39.798],[-80.869,39.757],[-80.829,39.714],[-80.865,39.692],[-80.88,39.621],[-80.937,39.613],[-81.045,39.536],[-81.102,39.487],[-81.131,39.446],[-81.17,39.439],[-81.21,39.393],[-81.271,39.386],[-81.346,39.346],[-81.386,39.343],[-81.407,39.388],[-81.468,39.404],[-81.558,39.339],[-81.569,39.268],[-81.68,39.274],[-81.691,39.226],[-81.727,39.216],[-81.755,39.181],[-81.745,39.098],[-81.813,39.082],[-81.802,39.045],[-81.766,39.02],[-81.781,38.925],[-81.813,38.946],[-81.845,38.929],[-81.856,38.893],[-81.888,38.874],[-81.928,38.891],[-81.899,38.926],[-81.942,38.994],[-81.982,38.994],[-82.028,39.029],[-82.05,38.997],[-82.093,38.974],[-82.143,38.898],[-82.143,38.841],[-82.218,38.796],[-82.183,38.706],[-82.172,38.619],[-82.193,38.593],[-82.251,38.599],[-82.294,38.575],[-82.305,38.491],[-82.323,38.449],[-82.405,38.439],[-82.531,38.405],[-82.595,38.422],[-82.595,38.422],[-82.603,38.46],[-82.649,38.49],[-82.725,38.558],[-82.8,38.563],[-82.847,38.595],[-82.879,38.69],[-82.868,38.728],[-82.893,38.756],[-82.969,38.729],[-83.022,38.729],[-83.055,38.695],[-83.119,38.666],[-83.155,38.621],[-83.263,38.622],[-83.31,38.601],[-83.328,38.638],[-83.367,38.658],[-83.468,38.676],[-83.521,38.703],[-83.615,38.684],[-83.665,38.628],[-83.765,38.652],[-83.783,38.695],[-83.837,38.718],[-83.848,38.747],[-83.952,38.786],[-84.071,38.77],[-84.214,38.805],[-84.232,38.828],[-84.232,38.884],[-84.289,38.956],[-84.325,39.028],[-84.429,39.055],[-84.444,39.115],[-84.473,39.122],[-84.501,39.097],[-84.551,39.099],[-84.602,39.074],[-84.677,39.098],[-84.731,39.145],[-84.756,39.146],[-84.821,39.105],[-84.821,39.105],[-84.821,39.31],[-84.814,39.548],[-84.814,39.927],[-84.803,40.303],[-84.803,41.488],[-84.806,41.696]]],"TN":[[[-89.734,36.001],[-89.691,36.02],[-89.681,36.085],[-89.602,36.119],[-89.605,36.171],[-89.706,36.235],[-89.695,36.253],[-89.587,36.239],[-89.533,36.252],[-89.537,36.275],[-89.612,36.309],[-89.612,36.341],[-89.526,36.342],[-89.508,36.373],[-89.544,36.424],[-89.519,36.479],[-89.541,36.498],[-89.541,36.498],[-89.487,36.497],[-89.487,36.497],[-89.494,36.47],[-89.447,36.464],[-89.419,36.499],[-89.419,36.499],[-89.3,36.507],[-88.999,36.502],[-88.546,36.502],[-88.055,36.497],[-88.033,36.552],[-88.069,36.678],[-87.85,36.664],[-87.854,36.634],[-87.444,36.641],[-87.114,36.642],[-86.59,36.653],[-86.565,36.634],[-86.508,36.653],[-86.332,36.649],[-86.034,36.63],[-85.833,36.622],[-85.488,36.615],[-85.291,36.627],[-85.025,36.619],[-84.842,36.605],[-84.544,36.596],[-84.272,36.592],[-83.988,36.59],[-83.69,36.583],[-83.676,36.601],[-83.676,36.601],[-83.557,36.598],[-83.277,36.598],[-83.259,36.594],[-82.696,36.593],[-82.477,36.596],[-81.935,36.594],[-81.924,36.616],[-81.648,36.612],[-81.676,36.588],[-81.676,36.588],[-81.709,36.537],[-81.694,36.468],[-81.716,36.458],[-81.741,36.402],[-81.705,36.338],[-81.766,36.338],[-81.795,36.358],[-81.834,36.348],[-81.91,36.302],[-82.028,36.13],[-82.078,36.106],[-82.132,36.106],[-82.147,36.149],[-82.215,36.159],[-82.247,36.131],[-82.29,36.135],[-82.351,36.117],[-82.405,36.087],[-82.459,36.007],[-82.559,35.954],[-82.613,35.971],[-82.595,36.031],[-82.631,36.066],[-82.75,36.006],[-82.821,35.922],[-82.875,35.952],[-82.911,35.927],[-82.9,35.873],[-82.994,35.774],[-83.08,35.789],[-83.155,35.764],[-83.184,35.73],[-83.241,35.726],[-83.256,35.696],[-83.313,35.655],[-83.349,35.661],[-83.367,35.639],[-83.446,35.611],[-83.485,35.568],[-83.773,35.562],[-83.826,35.524],[-83.884,35.517],[-83.913,35.476],[-83.959,35.463],[-84.02,35.41],[-84.006,35.372],[-84.038,35.35],[-84.02,35.301],[-84.099,35.247],[-84.2,35.244],[-84.211,35.266],[-84.289,35.225],[-84.322,34.989],[-84.322,34.989],[-84.979,34.988],[-85.467,34.983],[-85.607,34.984],[-85.607,34.984],[-85.826,34.989],[-86.396,34.992],[-86.529,34.99],[-86.863,34.992],[-87.437,35.003],[-87.663,35.003],[-88.202,35.008],[-88.202,34.995],[-88.202,34.995],[-88.927,34.995],[-89.487,34.994],[-90.309,34.995],[-90.309,34.995],[-90.298,35.038],[-90.208,35.026],[-90.176,35.112],[-90.144,35.135],[-90.101,35.117],[-90.065,35.138],[-90.118,35.188],[-90.075,35.225],[-90.097,35.25],[-90.151,35.256],[-90.165,35.296],[-90.108,35.305],[-90.108,35.343],[-90.075,35.384],[-90.129,35.414],[-90.136,35.377],[-90.18,35.382],[-90.169,35.422],[-90.086,35.479],[-90.057,35.403],[-90.018,35.468],[-90.05,35.504],[-90.032,35.554],[-90.0,35.562],[-89.921,35.513],[-89.91,35.548],[-89.943,35.556],[-89.946,35.602],[-89.853,35.638],[-89.864,35.671],[-89.907,35.651],[-89.939,35.666],[-89.961,35.724],[-89.907,35.759],[-89.874,35.741],[-89.813,35.76],[-89.781,35.805],[-89.742,35.806],[-89.702,35.834],[-89.774,35.865],[-89.742,35.907],[-89.655,35.887],[-89.655,35.926],[-89.72,35.968],[-89.734,36.001]]],"WI":[[[-90.653,46.925],[-90.635,46.943],[-90.528,46.968],[-90.51,46.957],[-90.549,46.916],[-90.635,46.906],[-90.653,46.925]],[[-90.775,47.024],[-90.65,47.055],[-90.61,47.008],[-90.56,47.037],[-90.553,46.999],[-90.61,46.991],[-90.671,46.949],[-90.711,46.985],[-90.768,47.003],[-90.775,47.024]],[[-90.793,46.785],[-90.732,46.801],[-90.617,46.875],[-90.567,46.847],[-90.675,46.819],[-90.657,46.789],[-90.718,46.785],[-90.79,46.753],[-90.793,46.785]],[[-92.014,46.706],[-91.942,46.68],[-91.82,46.69],[-91.644,46.734],[-91.576,46.758],[-91.511,46.758],[-91.339,46.818],[-91.249,46.841],[-91.228,46.863],[-91.167,46.844],[-91.141,46.873],[-91.052,46.881],[-90.973,46.942],[-90.922,46.931],[-90.872,46.961],[-90.836,46.958],[-90.75,46.888],[-90.8,46.823],[-90.887,46.756],[-90.854,46.693],[-90.912,46.663],[-90.951,46.597],[-90.905,46.583],[-90.754,46.646],[-90.736,46.692],[-90.585,46.6],[-90.538,46.581],[-90.506,46.589],[-90.416,46.566],[-90.416,46.566],[-90.395,46.533],[-90.352,46.538],[-90.352,46.538],[-90.352,46.538],[-90.352,46.538],[-90.316,46.517],[-90.219,46.503],[-90.118,46.36],[-90.122,46.337],[-89.092,46.138],[-88.783,46.016],[-88.74,46.027],[-88.679,46.014],[-88.665,45.989],[-88.615,45.989],[-88.604,46.016],[-88.507,46.018],[-88.5,45.997],[-88.424,45.979],[-88.381,45.991],[-88.295,45.951],[-88.245,45.963],[-88.101,45.922],[-88.101,45.881],[-88.076,45.863],[-88.137,45.819],[-88.073,45.78],[-87.997,45.796],[-87.965,45.759],[-87.879,45.755],[-87.857,45.727],[-87.811,45.711],[-87.782,45.674],[-87.825,45.662],[-87.775,45.598],[-87.803,45.539],[-87.793,45.498],[-87.814,45.464],[-87.861,45.435],[-87.85,45.402],[-87.875,45.381],[-87.85,45.341],[-87.85,45.341],[-87.85,45.341],[-87.85,45.341],[-87.753,45.35],[-87.696,45.39],[-87.656,45.369],[-87.649,45.339],[-87.689,45.298],[-87.742,45.197],[-87.735,45.172],[-87.689,45.148],[-87.66,45.107],[-87.592,45.095],[-87.592,45.095],[-87.628,45.046],[-87.631,44.977],[-87.764,44.966],[-87.839,44.931],[-87.829,44.891],[-87.868,44.84],[-87.9,44.827],[-87.94,44.756],[-87.983,44.72],[-88.008,44.631],[-87.997,44.609],[-88.044,44.566],[-87.972,44.53],[-87.929,44.536],[-87.904,44.582],[-87.811,44.637],[-87.775,44.639],[-87.721,44.693],[-87.721,44.724],[-87.61,44.839],[-87.516,44.869],[-87.477,44.863],[-87.437,44.893],[-87.383,44.865],[-87.405,44.905],[-87.362,44.988],[-87.265,45.082],[-87.24,45.168],[-87.197,45.163],[-87.121,45.191],[-87.118,45.241],[-87.057,45.293],[-86.978,45.29],[-86.985,45.216],[-87.042,45.211],[-87.05,45.089],[-87.093,45.055],[-87.121,45.058],[-87.139,45.013],[-87.19,44.968],[-87.172,44.931],[-87.218,44.898],[-87.204,44.875],[-87.269,44.847],[-87.315,44.794],[-87.344,44.719],[-87.405,44.627],[-87.437,44.605],[-87.47,44.552],[-87.545,44.321],[-87.513,44.241],[-87.52,44.18],[-87.563,44.144],[-87.645,44.105],[-87.656,44.052],[-87.685,44.02],[-87.735,43.881],[-87.728,43.81],[-87.699,43.767],[-87.706,43.68],[-87.782,43.578],[-87.807,43.461],[-87.879,43.37],[-87.911,43.236],[-87.882,43.17],[-87.9,43.138],[-87.872,43.065],[-87.897,43.016],[-87.846,42.962],[-87.846,42.889],[-87.825,42.835],[-87.768,42.785],[-87.782,42.708],[-87.821,42.616],[-87.8,42.492],[-87.8,42.492],[-88.094,42.496],[-88.64,42.495],[-88.787,42.492],[-89.483,42.501],[-89.666,42.505],[-90.481,42.507],[-90.643,42.509],[-90.643,42.509],[-90.643,42.541],[-90.707,42.634],[-90.768,42.651],[-90.937,42.683],[-91.055,42.738],[-91.102,42.883],[-91.145,42.905],[-91.145,42.963],[-91.174,43.039],[-91.177,43.132],[-91.145,43.152],[-91.123,43.197],[-91.059,43.248],[-91.106,43.314],[-91.202,43.349],[-91.199,43.413],[-91.235,43.455],[-91.217,43.5],[-91.217,43.5],[-91.246,43.546],[-91.231,43.583],[-91.267,43.615],[-91.274,43.676],[-91.246,43.773],[-91.278,43.838],[-91.386,43.955],[-91.439,44.002],[-91.579,44.027],[-91.709,44.104],[-91.719,44.129],[-91.816,44.164],[-91.877,44.203],[-91.895,44.275],[-91.924,44.288],[-91.924,44.333],[-91.974,44.368],[-92.053,44.401],[-92.233,44.445],[-92.283,44.478],[-92.319,44.545],[-92.362,44.559],[-92.541,44.567],[-92.574,44.605],[-92.624,44.619],[-92.62,44.639],[-92.731,44.714],[-92.789,44.737],[-92.807,44.768],[-92.764,44.837],[-92.775,44.901],[-92.749,44.937],[-92.771,44.973],[-92.764,45.028],[-92.803,45.058],[-92.746,45.107],[-92.767,45.186],[-92.753,45.213],[-92.76,45.291],[-92.699,45.333],[-92.703,45.358],[-92.649,45.399],[-92.645,45.442],[-92.728,45.515],[-92.724,45.541],[-92.775,45.569],[-92.81,45.561],[-92.886,45.579],[-92.889,45.625],[-92.864,45.723],[-92.785,45.765],[-92.714,45.892],[-92.642,45.932],[-92.552,45.952],[-92.523,45.985],[-92.473,45.973],[-92.437,46.021],[-92.351,46.015],[-92.329,46.066],[-92.294,46.075],[-92.294,46.663],[-92.215,46.649],[-92.175,46.686],[-92.207,46.703],[-92.15,46.715],[-92.139,46.74],[-92.089,46.749],[-92.014,46.706]]]}


# -------- v33_data --------
def storydata33(db,args):
    """Aggregate the linked VoLTE cohort and the independent GMLC cohort for the presentation.
    Assumes build_episodes, geo32, voice_data32 and mme_table have run. Only return group counts.
    """
    q=db.execute
    out={}
    def counts(labels, values):
        return {name:int(x or 0) for name,x in zip(labels,values)}
    leg_names=('ss','ss_answer','ss_rna','sp','sp_answer','sp_rna')
    leg_sql="""
        countif(hit AND next_term='E911_SR'),
        countif(hit AND next_term='E911_SR' AND after_flow='Answered'),
        countif(hit AND next_term='E911_SR' AND after_flow='RNA'),
        countif(hit AND next_term='E911_PR'),
        countif(hit AND next_term='E911_PR' AND after_flow='Answered'),
        countif(hit AND next_term='E911_PR' AND after_flow='RNA')"""
    voice_names=('traffic','sr','rna','retries','repeat','answers','unknown',
                 'devices','days','early_n','early_y','later_n','later_y')+leg_names
    voice_sql="""
        count(*),countif(sr),countif(sr AND flow='RNA'),countif(hit),countif(bad),
        countif(hit AND after_flow='Answered'),countif(hit AND after_flow='Unknown'),
        count(DISTINCT case_device) FILTER(WHERE bad),count(DISTINCT dy) FILTER(WHERE bad),
        countif(period='Early'),countif(period='Early' AND bad),
        countif(period='Later'),countif(period='Later' AND bad),""" + leg_sql
    def whole(cond):
        return counts(voice_names, q('SELECT '+voice_sql+' FROM v32_v WHERE '+cond).fetchone())
    out['overall']=whole('true')
    out['ca']=whole("state IN ('CA','CALIFORNIA')")
    out['rest']=whole("state IS NULL OR state NOT IN ('CA','CALIFORNIA')")
    out['early']=whole("period='Early'")
    out['later']=whole("period='Later'")
    # Keep denominators comparable: subtract traffic only within each actual market or PSAP.
    out['sd_without']=whole("""market='SAN DIEGO' AND NOT
         coalesce(site='14027' AND ps IN ('60730003','60730023'),false)""")
    out['persistent_without']=whole("""ps='60730006' AND
         (site IS NULL OR site NOT IN ('13962','136869'))""")
    def ranked(keys, fixed=(), limit=8):
        # Select additional groups by repeat cases only, then count all eligible traffic in those
        # groups. Fixed targets remain available when they have no events or no exposure.
        names=','.join(keys)
        valid=' AND '.join(k+' IS NOT NULL' for k in keys)
        targets=[tuple(a.split('|')) for a in fixed]
        if limit:
            top=q(f"""SELECT {names} FROM v32_v WHERE bad AND {valid}
                 GROUP BY {names} ORDER BY count(*) DESC,{names} LIMIT {limit}""").fetchall()
            targets=list(dict.fromkeys(targets+top))
            if not targets: return {}
            # Permanent IDs are never coerced to numbers; group labels remain SQL parameters.
            placeholders=','.join('('+','.join('?' for k in keys)+')' for t in targets)
            condition=f' SEMI JOIN (VALUES {placeholders}) AS chosen({names}) USING({names})'
            params=[x for t in targets for x in t]
        else:
            condition=''
            params=[]
        recs=q(f"""SELECT {names},{voice_sql} FROM v32_v {condition}
                   WHERE {valid} GROUP BY {names} ORDER BY countif(bad) DESC,{names}""",params).fetchall()
        data={'|'.join(row[:len(keys)]):counts(voice_names,row[len(keys):]) for row in recs}
        for key in fixed:
            data.setdefault(key,dict.fromkeys(voice_names,0))
        return data
    out['states']=ranked(['state'],limit=0)
    out['markets']=ranked(['market'],('SAN DIEGO','LA CORE','SF SOUTH','SF NORTH'),10)
    out['psaps']=ranked(['ps'],('60730006','60730005','60730023','60730003','60950014','60850001'),12)
    out['sites']=ranked(['site'],('14027','13311','13962','136869','115521'),8)
    out['pairs']=ranked(['site','ps'],('14027|60730003','14027|60730023','13962|60730006',
                  '136869|60730006','13311|60850001','115521|60730005'),8)
    out['market_psaps']=ranked(['market','ps'],('SAN DIEGO|60730003','SAN DIEGO|60730023',
                  'SAN DIEGO|60730006','SAN DIEGO|60730005','SF SOUTH|60950014','SF NORTH|60950014'),8)
    out['cell_psaps']=ranked(['cell','ps'],('310410080243977|60730023','310410080728584|60730006'),6)
    out['pools']=ranked(['pool'],('M-SW-E',)+tuple(FOCUS),0)
    coverage={'site':'site','market':'market','state':'state','psap':'ps','esroute':'esroute'}
    cov_sql=','.join('count('+k+'),count('+k+') FILTER(WHERE bad)' for k in coverage.values())
    cov_row=q('SELECT '+cov_sql+' FROM v32_v').fetchone()
    out['coverage']={k:counts(('traffic','repeat'),cov_row[2*j:2*j+2]) for j,k in enumerate(coverage)}
    # Reproduce the V32 within-pair comparisons. Unknown fields cannot qualify as unchanged.
    leg_filters={'all':'true','same':"d='Same' AND c='Same' AND s='Same'",
        'changed_hosts':"d='Same' AND c='Same' AND ec_change='Changed' AND sbc_change='Changed'",
        'same_hosts':"d='Same' AND c='Same' AND ec_change='Same' AND sbc_change='Same'",
        'changed_all':"d='Changed' AND c='Changed' AND s='Changed'"}
    sql="""WITH comp AS (
        SELECT v.hit,v.next_term,v.after_flow,r.ps_change d,
          switchof(v.cell,CASE WHEN r.next_cell NOT IN ('0','-1') THEN r.next_cell END) c,
          switchof(v.site,a.site) s,r.ec_change,r.sbc_change
        FROM (SELECT * FROM v32_v WHERE hit) v JOIN returns r USING(gid)
        LEFT JOIN geo32 a ON a.gid=r.nextid
    ) """
    queries=[f"SELECT '{key}',{leg_sql} FROM comp WHERE {cond}" for key,cond in leg_filters.items()]
    out['legs']={row[0]:counts(leg_names,row[1:]) for row in q(sql+' UNION ALL '.join(queries)).fetchall()}
    if out['legs']['all']!= {k:out['overall'][k] for k in leg_names}:
        raise ValueError('The retry comparison no longer agrees with the linked episode count.')
    for key in ('traffic','sr','rna','retries','repeat','answers','unknown'):
        if out['overall'][key]!=out['ca'][key]+out['rest'][key] or out['overall'][key]!=out['early'][key]+out['later'][key]:
            raise ValueError('The geographic or period split changed the number of episodes.')
    # The exact V31 combination is optional. Preserve the difference between no match and no source.
    has_cause=q("SELECT count(*) FROM information_schema.tables WHERE table_name='cause_by_call'").fetchone()[0]
    sig_names=('e486','match','match_retry','match_repeat','other','other_retry','other_repeat','pr_rna','pr_match')
    if has_cause:
        hit="""coalesce(c.reg_group='401 without 403' AND c.p1='0' AND c.p2c IS NULL
            AND c.e1='486' AND c.e2='0' AND c.a1='0' AND c.a2 IS NULL AND c.s1='-300' AND c.s2 IS NULL,false)"""
        cause_join=' LEFT JOIN cause_by_call c USING(gid)'
        available="coalesce(c.reg_group NOT IN ('Unavailable','Unparsed'),false)"
    else:
        hit='false'
        cause_join=''
        available='false'
    sig=q(f"""WITH pats AS (
          SELECT e.term='E911_SR' sr,e.ecode,e.rpt120 retry,e.after_flow='RNA' again,
                 {hit} AS exact_pattern,{available} AS has_registration
          FROM episodes e {cause_join}
          WHERE e.svc='VOLTE' AND e.flow='RNA' AND e.term IN ('E911_SR','E911_PR'))
        SELECT countif(sr AND ecode='486'),countif(sr AND exact_pattern),
               countif(sr AND exact_pattern AND retry),countif(sr AND exact_pattern AND retry AND again),
               countif(sr AND NOT exact_pattern),countif(sr AND NOT exact_pattern AND retry),
               countif(sr AND NOT exact_pattern AND retry AND again),countif(NOT sr),
               countif(NOT sr AND exact_pattern),countif(sr AND has_registration),countif(sr AND ecode IS NOT NULL)
        FROM pats""").fetchone()
    out['sig']=counts(sig_names+('registration_known','e_known'),sig)
    if not has_cause or not out['sig']['registration_known']:
        for key in ('match','match_retry','match_repeat','other','other_retry','other_repeat','pr_match'):
            out['sig'][key]=None
    pools=','.join(map(quote,FOCUS))
    ov_names=('known','first3002','first4225','ans_known','ans4225','inc_retries','inc_focus','inc_repeat','inc_pool_unknown','inc_repeat_focus')
    ov=q(f"""WITH same_attempt AS (
         SELECT v.bad,v.after_flow,g.first0,v.pool,
            g.t0>=timestamp '{INC_FROM}' AND g.t0<timestamp '{INC_UNTIL}' AS inc
         FROM (SELECT gid,bad,after_flow,pool FROM v32_v WHERE hit) v JOIN g USING(gid))
         SELECT count(first0) FILTER(WHERE bad),countif(bad AND first0=3002),countif(bad AND first0=4225),
           count(first0) FILTER(WHERE after_flow='Answered'),countif(after_flow='Answered' AND first0=4225),
           countif(inc),countif(inc AND pool IN ({pools})),countif(inc AND bad),countif(inc AND pool IS NULL),
           countif(inc AND pool IN ({pools}) AND bad)
         FROM same_attempt""").fetchone()
    out['overlap']=counts(ov_names,ov)
    # Independent positioning population, including calls without an IMS match.
    mm_names=('n','known','c3002','zero','z3002','z4225','timed','band','days')
    mm_sql="""count(*),count(rc),countif(rc=3002),countif(loc=0),
        countif(loc=0 AND rc=3002),countif(loc=0 AND rc=4225),
        countif(rc=3002 AND delay_s IS NOT NULL),countif(rc=3002 AND delay_s BETWEEN 35 AND 35.3),
        count(DISTINCT t0x)"""
    mm_where='lsr=1 AND loc IN (0,1) AND pool IS NOT NULL AND secs>30 AND isfinite(secs)'
    mm_phases={'Baseline':'baseline','Incident':'incident','Follow-up':'follow'}
    def blank():
        return {key:dict.fromkeys(mm_names,0) for key in mm_phases.values()}
    out['mme']={key:blank() for key in tuple(FOCUS)+('total',)}
    out['mme_other']=blank()
    for row in q(f"""WITH m AS (
          SELECT phase,pool,t0x,rc,loc,delay_s,pool IN ({pools}) AS focus
          FROM mm_all WHERE {mm_where} AND phase<>'Context')
          SELECT CASE WHEN grouping(pool)=1 THEN if(focus,'total','other') ELSE pool END AS grp,
           phase,{mm_sql} FROM m GROUP BY GROUPING SETS ((focus,phase),(focus,pool,phase))
          HAVING grouping(pool)=1 OR focus""").fetchall():
        group,phase=row[:2]
        dest=out['mme_other'] if group=='other' else out['mme'][group]
        dest[mm_phases[phase]]=counts(mm_names,row[2:])
    out['mme_daily']=[dict(date=str(row[0]),pool=row[1],**counts(mm_names,row[2:]))
        for row in q(f"""SELECT t0x,pool,{mm_sql} FROM mm_all
             WHERE {mm_where} AND pool IN ({pools}) GROUP BY t0x,pool ORDER BY t0x,pool""").fetchall()]
    out['mme_psaps']={key:blank() for key in ('180970008','390350010')}
    for row in q(f"""WITH eligible AS (
            SELECT gid,phase,pool,t0x,rc,loc,delay_s FROM mm_all
            WHERE {mm_where} AND phase<>'Context' AND pool IN ({pools})),
        sample AS (SELECT m.*,g.ps FROM eligible m JOIN g USING(gid)
          WHERE (m.pool='M-NC-E' AND g.ps='180970008') OR (m.pool='M-NC-N' AND g.ps='390350010'))
        SELECT ps,phase,{mm_sql} FROM sample GROUP BY ps,phase""").fetchall():
        out['mme_psaps'][row[0]][mm_phases[row[1]]]=counts(mm_names,row[2:])
    return out



# -------- v33_extra --------
def timeplots33(db,args):
    """Produce presentation series with cohort denominators. No subscriber keys in the output."""
    from datetime import timezone
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

    q=db.execute
    out={}
    markets=('SAN DIEGO','LA CORE','SF SOUTH','SF NORTH')
    market_filter=','.join(map(quote,markets))
    # Convert UTC hours (not individual rows) to Pacific time, respecting seasonal shifts.
    # Windows may not have an IANA timezone database; DuckDB offers a second source.
    try:
        pacific=ZoneInfo('America/Los_Angeles')
    except ZoneInfoNotFoundError:
        pacific=None
    def hour_local(t):
        if pacific is not None:
            return t.replace(tzinfo=timezone.utc).astimezone(pacific).hour
        return q("""SELECT hour(timezone('America/Los_Angeles',timezone('UTC',?::timestamp)))""",[t]).fetchone()[0]
    market_history=q(f"""SELECT date_trunc('hour',e.t0),v.market,countif(v.sr),count(*)
        FROM (SELECT gid,sr,market FROM v32_v WHERE market IN ({market_filter})) v
        JOIN episodes e USING(gid) GROUP BY 1,2 ORDER BY 1,2""").fetchall()
    hours=[dict(hour=h,sr=0,total=0) for h in range(24)]
    daily={}
    hour_index={}
    for utc,market,sr,total in market_history:
        key=(str(utc.date()),market)
        row=daily.setdefault(key,dict(date=key[0],market=market,sr=0,total=0))
        if utc not in hour_index:
            hour_index[utc]=hour_local(utc)
        hr=hours[hour_index[utc]]
        for series in (row,hr):
            series['sr']+=int(sr or 0)
            series['total']+=total
    out['daily']=[daily[k] for k in sorted(daily)]
    out['hours']=hours
    groups=('MGCF','other','unknown')
    out['providers']={p:dict(total=0,sr=0,retries=0,repeat=0) for p in groups}
    for p,n,s,r,y in q("""SELECT CASE WHEN provider IS NULL THEN 'unknown'
            WHEN provider='MGCF' THEN 'MGCF' ELSE 'other' END grp,
        count(*),countif(sr),countif(hit),countif(bad) FROM v32_v GROUP BY 1""").fetchall():
        out['providers'][p]=dict(total=n,sr=int(s or 0),retries=int(r or 0),repeat=int(y or 0))
    # Dated cases selected in the previous screen, never reselected on the current outcome.
    windows=(('2026-12-17 00:30','60730023','14027'),
             ('2026-12-13 18:45','60850001','13311'),
             ('2026-11-27 21:30','60370040','283626'))
    sd_psaps=('60730003','60730005','60730006','60730023')
    psaps=','.join(map(quote,sd_psaps))
    # The first named observation per device, destination and 15-minute quarter is selected
    # BEFORE binning that same record into five minutes. The five-minute bars therefore
    # reconcile to the V32 all-service window cohort. Controls exclude the event date.
    q(f"""CREATE OR REPLACE TEMP TABLE timeplot_episodes33 AS
        WITH firsts AS (
            SELECT gid,period,ps,t0,time_bucket(INTERVAL '15 minutes',t0) bucket,
               CASE WHEN cell NOT IN ('0','-1') THEN cell END cell, term,provider,after_flow,
               flow='RNA' AND rpt120 hit,coalesce(term='E911_SR',false) AS sr,
               coalesce(term='E911_PR',false) AS pr
            FROM episodes WHERE dev IS NOT NULL AND flow IN ('Answered','RNA','Blocked','Dropped','Redirect')
            AND ((ps IN ({psaps}) AND hour(t0)=0) OR (ps='60850001' AND hour(t0)=18)
                 OR (ps='60370040' AND hour(t0)=21))
            QUALIFY row_number() OVER (PARTITION BY period,ps,dev,time_bucket(INTERVAL '15 minutes',t0)
                ORDER BY t0,gid)=1
        )
        SELECT f.*,a.site FROM firsts f LEFT JOIN geo32 a USING(gid)""")
    try:
        fields=('total','sr','pr','other','retries','sr_retries','repeat','sr_repeat','mgcf','provider_known')
        timeline=[dict(minute=m,**dict.fromkeys(fields,0)) for m in range(0,60,5)]
        for row in q(f"""SELECT floor(minute(t0)/5)::INTEGER i,count(*),countif(sr),countif(pr),
            countif(NOT sr AND NOT pr),countif(hit),countif(hit AND sr),
            countif(hit AND after_flow='RNA'),countif(hit AND sr AND after_flow='RNA'),
            countif(provider='MGCF'),count(provider)
            FROM timeplot_episodes33 WHERE ps IN ({psaps}) AND t0>=timestamp '2026-12-17 00:00'
                 AND t0<timestamp '2026-12-17 01:00' GROUP BY 1 ORDER BY 1""").fetchall():
            timeline[row[0]].update({k:int(v or 0) for k,v in zip(fields,row[1:])})
        out['timeline']=timeline
        comparison=q(f"""SELECT count(*),countif(sr),countif(pr),countif(NOT sr AND NOT pr),
            countif(hit),countif(hit AND sr),countif(hit AND after_flow='RNA'),
            countif(hit AND sr AND after_flow='RNA'),countif(provider='MGCF'),count(provider)
            FROM timeplot_episodes33 WHERE ps IN ({psaps}) AND hour(t0)=0 AND t0::DATE<>date '2026-12-17'
            AND period=if(date '2026-12-17'<?::DATE,'Early','Later')""",[args.split]).fetchone()
        out['ordinary_hour']={k:int(v or 0) for k,v in zip(fields,comparison)}
        out['bursts']=[]
        for stamp,psap,site in windows:
            # The window site is fixed. Recompute the actual leader as a separate field.
            stats=q("""WITH w AS (
                  SELECT *,hit AND sr AS sr_retry,site=? AS this_site
                  FROM timeplot_episodes33 WHERE ps=? AND bucket=?::TIMESTAMP)
                SELECT count(*),countif(sr_retry),count(site) FILTER(WHERE sr_retry),
                       countif(sr_retry AND this_site),
                       count(DISTINCT cell) FILTER(WHERE sr_retry AND this_site),
                       countif(sr_retry AND this_site AND after_flow='RNA'),
                       (SELECT site FROM w WHERE sr_retry AND site IS NOT NULL
                         GROUP BY site ORDER BY count(*) DESC,site LIMIT 1)
                FROM w""",[site,psap,stamp]).fetchone()
            usual,support=q("""SELECT countif(site=?),count(site) FROM timeplot_episodes33
                 WHERE ps=? AND hour(bucket)=hour(?::TIMESTAMP)
                 AND bucket::DATE<>?::TIMESTAMP::DATE AND period=if(?::TIMESTAMP<?::TIMESTAMP,'Early','Later')""",
                 [site,psap,stamp,stamp,stamp,args.split]).fetchone()
            out['bursts'].append(dict(stamp=stamp,psap=psap,site=site,
                named=stats[0],sr_retries=int(stats[1] or 0),mapped=stats[2],at_site=int(stats[3] or 0),
                cells=stats[4],repeat=int(stats[5] or 0),leader=stats[6],usual=int(usual or 0),support=support))
        out['cross_site']=[list(z) for z in q("""SELECT strftime(x.bucket,'%H:%M'),count(DISTINCT e.dev),
            count(*),countif(x.after_flow='RNA'),countif(x.ps='60730023'),countif(x.ps='60730003')
            FROM timeplot_episodes33 x JOIN episodes e USING(gid)
            WHERE x.ps IN ('60730023','60730003') AND x.site='14027' AND x.sr AND x.hit
                AND x.bucket IN (timestamp '2026-12-17 00:15',timestamp '2026-12-17 00:30')
            GROUP BY x.bucket ORDER BY x.bucket""").fetchall()]
    finally:
        q("DROP TABLE timeplot_episodes33")
    pools=','.join(map(quote,FOCUS))
    elig=f"""lsr=1 AND loc IN (0,1) AND pool IN ({pools})
                AND secs>30 AND isfinite(secs) AND phase='Incident'"""
    labels=['<1','1–<5','5–<15','15–<30','30–<35','35–35.3','>35.3']
    bins=('delay_s<1','delay_s>=1 AND delay_s<5','delay_s>=5 AND delay_s<15',
          'delay_s>=15 AND delay_s<30','delay_s>=30 AND delay_s<35',
          'delay_s BETWEEN 35 AND 35.3','delay_s>35.3')
    hist=','.join(f'countif({cond})' for cond in bins)
    out['bin_labels']=labels
    out['timing']={k:dict(n=0,timed=0,median=None,p95=None,band=0,bins=[0]*len(labels))
                   for k in ('3002','2001')}
    for row in q(f"""SELECT rc,count(*),count(delay_s),median(delay_s),
                        quantile_cont(delay_s,0.95),{hist}
                  FROM mm_all WHERE {elig} AND rc IN (3002,2001)
                  GROUP BY rc""").fetchall():
        rc,n,timed,mid,p95=row[:5]
        freq=[int(v or 0) for v in row[5:]]
        if sum(freq)!=timed:
            raise ValueError('Positioning delay bins did not partition the timed sample.')
        out['timing'][str(rc)]=dict(n=n,timed=timed,median=mid,p95=p95,band=freq[5],bins=freq)
    # PSAP_ID is a recorded destination, not a coordinate. Link only via explicit PSAP keys.
    out['mapmetrics']={
      'ca':{ps:[int(s or 0),n] for ps,s,n in q("""SELECT ps,countif(sr),count(*) FROM v32_v
               WHERE state IN ('CA','CALIFORNIA') AND ps IS NOT NULL GROUP BY ps ORDER BY ps""").fetchall()},
      'nc':{ps:[int(s or 0),n] for ps,s,n in q(f"""WITH eligible AS (
                SELECT gid,rc FROM mm_all WHERE {elig})
               SELECT g.ps,countif(rc=3002),count(rc) FROM eligible e JOIN g USING(gid)
               WHERE g.ps IS NOT NULL GROUP BY g.ps ORDER BY g.ps""").fetchall()}}
    return out



# -------- v33_maps --------

def psapmaps33(folder, metrics, override=None, id_field=None, name_field=None):
    """Join eligible PSAP traffic to local polygons without exposing device records.

    Native MapInfo needs pyogrio. Polygon drawing needs shapely>=2 and pyproj>=3.5.
    GeoJSON defaults to WGS84. Delimited geometry accepts lon/lat WKT, SRID-prefixed
    WKT, or WKT plus EPSG/CRS. A name-only file still provides a destination lookup.
    """
    import csv, json, re, math, warnings
    from collections import defaultdict
    from pathlib import Path

    result = dict(note="", names={}, counties={}, ca=[], nc=[], views={})
    def finish(message):
        result['note'] = message
        return result
    def sibling(p):
        if p.is_file():
            return p
        if p.parent.is_dir():
            return next((q for q in p.parent.iterdir()
                         if q.name.casefold()==p.name.casefold() and q.is_file()),None)
    roots = list(dict.fromkeys([Path(folder), Path(folder).parent, Path(__file__).resolve().parent, Path.cwd()]))
    try:
        if override:
            path = sibling(Path(override).expanduser())
        else:
            path = next((file for r in roots for sub in ('psap','PSAP','')
                         for ext in ('tab','geojson','tsv','csv','json')
                         if (file := sibling(r/sub/('Final_Join.'+ext)))), None)
        if not path:
            return finish(("The selected PSAP file was not found." if override else
                           "No PSAP boundary file was found.")+
                          " Place Final_Join.tab and its companion files in data/psap or use --psap-file.")
        if path.suffix.lower() not in ('.tab','.geojson','.json','.tsv','.csv','.txt'):
            return finish("Use a MapInfo .tab, GeoJSON or delimited PSAP file.")
        if path.stat().st_size > 384*1024**2:
            return finish("The PSAP file exceeds 384 MB. Export just the study regions and matching IDs.")
        with path.open('rb') as stream:
            sample = stream.read(4096)
    except OSError:
        return finish("The PSAP file cannot be opened. Check the local path and read permissions.")

    def clean(value):
        return '' if value is None else ' '.join(str(value).split())
    def idtext(v):
        s = clean(v)
        return re.sub(r'(?<=\d)\.0+$','',s) if re.fullmatch(r'\d+\.0+',s) else s
    def normalized(v):
        return re.sub('[^A-Z0-9]','',clean(v).upper())
    groups = {k:{idtext(i) for i,c in (metrics.get(k) or {}).items()
                 if idtext(i) and c and len(c)>1 and c[1]} for k in ('ca','nc')}
    requested = groups['ca'] | groups['nc'] | set(metrics.get('lookup',()))
    if not requested:
        return finish("No PSAPs have an eligible denominator for these two maps.")
    numeric = defaultdict(set)
    for i in requested:
        if i.isascii() and i.isdigit():
            numeric[i.lstrip('0') or '0'].add(i)
    def key(v):
        s = idtext(v)
        if s in requested:
            return s
        if s.isascii() and s.isdigit():
            hits = numeric.get(s.lstrip('0') or '0',())
            if len(hits)==1:
                return next(iter(hits))
    class MapInput(Exception):
        pass
    def pick(fields,explicit,choices,label):
        lookup = {normalized(f):f for f in fields}
        if explicit:
            if normalized(explicit) not in lookup:
                raise MapInput(f"Requested {label} field missing. Available columns include "+', '.join(map(str,fields[:12]))+".")
            return lookup[normalized(explicit)]
        return next((lookup[f] for f in choices if f in lookup),None)
    def columns(fields):
        ident = pick(fields,id_field,('NENAID','PSAPID','NENA','PSAPCODE','PSAPNUM','ID'),'PSAP ID')
        name = pick(fields,name_field,('AGENCYNAME','AGENCY_NAM'.replace('_',''),'AGENCYNAM','AGENCY','PSAPNAME',
                     'PSAPNAM','PSAPAGENCY','ENTITYNAME','PSAP','NAME','AGENCYNA','PSAPNA','AGENCY1'),'agency')
        county = pick(fields,None,('COUNTYNAME','COUNTYNM','COUNTYNAM','COUNTY','CNTYNAME','CNTY'),'county')
        if not ident:
            raise MapInput("No NENA_ID or PSAP_ID column. Specify --psap-id-field using a column such as "+
                           ', '.join(map(str,fields[:8]))+".")
        return ident,name,county
    ext = path.suffix.lower()
    is_native = ext=='.tab' and sample.lstrip(b'\xef\xbb\xbf \r\n\t').lower().startswith(b'!table')
    is_json = ext in ('.geojson','.json') or sample.lstrip(b'\xef\xbb\xbf \r\n\t').startswith(b'{')
    def records():
        if is_native:
            try:
                import pyogrio
                from pyogrio import raw
            except ImportError:
                raise MapInput("Native MapInfo requires pyogrio. Install pyogrio, shapely and pyproj for local maps.")
            # Do not let a TAB descriptor open remote or virtual sources.
            header = sample.lower()
            if b'://' in header or b'/vsi' in header or b'\\\\' in header:
                raise MapInput("Use a local native MapInfo table with companion files in the same directory.")
            parts = {p.suffix.casefold():p for p in path.parent.iterdir()
                     if p.stem.casefold()==path.stem.casefold()}
            if not ('.dat' in parts or '.dbf' in parts):
                raise MapInput("Keep the matching .dat, .map and .id files beside Final_Join.tab. A MapInfo descriptor alone contains no boundaries.")
            if '.map' in parts and parts['.map'].stat().st_size>512*1024**2:
                raise MapInput("MapInfo geometry exceeds 512 MB. Export the two study regions to smaller files.")
            info = pyogrio.read_info(path)
            if info.get('driver') != 'MapInfo File':
                raise MapInput("The .tab descriptor does not identify a native MapInfo table.")
            if int(info.get('features') or 0)>150000:
                raise MapInput("More than 150,000 PSAP features. Filter the source to the study area.")
            fields = list(info['fields'])
            ident,name,county = columns(fields)
            keep = list(dict.fromkeys(f for f in (ident,name,county) if f))
            meta,_,shapes,arrays = raw.read(path,columns=keep,force_2d=True,max_features=150001)
            indexed = dict(zip(meta['fields'],arrays))
            for j,v in enumerate(indexed[ident]):
                i = key(v)
                if i:
                    yield (i,indexed[name][j] if name else None,indexed[county][j] if county else None,
                           shapes[j] if shapes is not None else None,'wkb',info.get('crs'))
        elif is_json:
            with path.open(encoding='utf-8-sig') as f:
                data = json.load(f)
            if not isinstance(data,dict) or data.get('type')!='FeatureCollection':
                raise MapInput("GeoJSON must be a FeatureCollection with PSAP identifiers in properties.")
            features = data.get('features') or []
            if len(features)>150000:
                raise MapInput("More than 150,000 PSAP features. Filter the source to the study area.")
            fields = list(dict.fromkeys(k for ft in features[:100] for k in (ft.get('properties') or {})))
            if features and all(ft.get('id') is not None for ft in features[:100]) and 'id' not in fields:
                fields.append('id')
            ident,name,county = columns(fields)
            crs = 'EPSG:4326' if not data.get('crs') else (data['crs'].get('properties') or {}).get('name')
            for ft in features:
                row = ft.get('properties') or {}
                i = key(row.get(ident,ft.get('id') if ident=='id' else None))
                if i:
                    yield i,row.get(name),row.get(county),ft.get('geometry'),'geojson',crs
        else:
            enc = 'utf-16' if sample.startswith((b'\xff\xfe',b'\xfe\xff')) else 'utf-8-sig'
            try:
                prefix = sample.decode(enc)
            except UnicodeDecodeError:
                enc,prefix = 'cp1252',sample.decode('cp1252','replace')
            first = prefix.splitlines()[0] if prefix.strip() else ''
            delim = '\t' if '\t' in first else (';' if ';' in first else ('|' if '|' in first else ','))
            old = csv.field_size_limit()
            try:
                csv.field_size_limit(32*1024**2)
                with path.open(encoding=enc,newline='') as f:
                    reader = csv.DictReader(f,delimiter=delim)
                    fields = reader.fieldnames or []
                    ident,name,county = columns(fields)
                    geocol = pick(fields,None,('WKT','GEOMWKT','GEOMETRYWKT','WKTGEOMETRY','GEOMETRY','GEOM','SHAPE','OGRGEOMETRY','GEOJSON'),'geometry')
                    crscol = pick(fields,None,('EPSG','CRS','SRID'),'CRS')
                    for j,row in enumerate(reader):
                        if j>=150000:
                            raise MapInput("More than 150,000 PSAP rows. Filter the source to the study area.")
                        i = key(row.get(ident))
                        if i:
                            val = (row.get(geocol) or '').strip() if geocol else ''
                            crs = clean(row.get(crscol)) or 'EPSG:4326'
                            if val.upper().startswith('SRID=') and ';' in val:
                                srid,val = val.split(';',1)
                                crs = srid[5:].strip()
                            yield i,row.get(name),row.get(county),val,'wkt',crs
            finally:
                csv.field_size_limit(old)

    matches, labels, counties, raw_shapes = set(), defaultdict(set), defaultdict(set), []
    try:
        for i,label,county,geom,kind,crs in records():
            matches.add(i)
            for col,v in ((labels,label),(counties,county)):
                val = clean(v)
                if val and val.upper() not in ('NAN','NONE','N/A','NULL','UNKNOWN'):
                    col[i].add(val[:130])
            if geom and (i in groups['ca'] or i in groups['nc']):
                raw_shapes.append((i,geom,kind,crs))
    except MapInput as exc:
        return finish(str(exc))
    except (ValueError,TypeError,AttributeError,KeyError,IndexError,OSError,RuntimeError,csv.Error) as exc:
        return finish("Could not read PSAP boundaries ("+type(exc).__name__+
                      "). Check the file, encoding, geometry and the .dat, .map and .id companions for native MapInfo.")
    if not matches:
        return finish("No eligible PSAP IDs match the boundary file. Verify NENA_ID against PSAP_ID, ID formatting and the study area.")
    result['names'] = {i:next(iter(s)) for i,s in labels.items() if len(s)==1}
    result['counties'] = {i:next(iter(s)) for i,s in counties.items() if len(s)==1}
    if not raw_shapes:
        return finish(f"{len(matches):,} PSAP IDs matched, but no shapes were supplied. Include the MapInfo .map and .id files, GeoJSON polygons or a WKT column.")
    try:
        import shapely as sh
        import numpy as np
        from pyproj import Transformer, network
        if not hasattr(sh,'from_wkt'):
            raise ImportError()
    except ImportError:
        return finish(f"{len(matches):,} PSAP IDs matched. To draw polygons, install shapely>=2 and pyproj>=3.5.")
    # A single planar CRS enables equal-area maps of the contiguous US. Missing
    # source CRS in a native table is never guessed. Only one transform per CRS.
    transformers = {}
    projected = defaultdict(list)
    skipped = 0
    online = network.is_network_enabled()
    network.set_network_enabled(False)
    try:
        def transform(crs):
            if not crs:
                raise ValueError('No projection')
            if crs not in transformers:
                if len(transformers)>32 or '://' in str(crs) and not str(crs).startswith('http://www.opengis.net/def/crs/'):
                    raise ValueError('Invalid reference')
                transformers[crs] = Transformer.from_crs(crs, 'EPSG:5070', always_xy=True)
            return transformers[crs]
        def parts(g):
            if g.geom_type=='Polygon':
                if not g.is_empty and g.area>0:
                    yield g
            elif g.geom_type in ('MultiPolygon','GeometryCollection'):
                for sub in g.geoms:
                    yield from parts(sub)
        with warnings.catch_warnings():
            warnings.simplefilter('ignore',RuntimeWarning)
            for i,geom,kind,crs in raw_shapes:
                try:
                    if kind=='wkb':
                        g = sh.from_wkb(geom)
                    elif kind=='geojson':
                        g = sh.from_geojson(json.dumps(geom))
                    elif geom.startswith('{'):
                        g = sh.from_geojson(geom)
                    else:
                        g = sh.from_wkt(geom)
                    trans = transform(crs)
                    if trans.source_crs.is_geographic:
                        x0,y0,x1,y1 = g.bounds
                        if not (-180<=x0<=x1<=180 and -90<=y0<=y1<=90):
                            raise ValueError('Invalid geographic coordinates')
                    g = sh.transform(g,lambda arr:np.column_stack(trans.transform(arr[:,0],arr[:,1],errcheck=True)))
                    if not all(math.isfinite(n) for n in g.bounds):
                        raise ValueError('Invalid projected bounds')
                    p = list(parts(g if g.is_valid else sh.make_valid(g)))
                    if not p:
                        raise ValueError('Not a polygon')
                    projected[i].extend(p)
                except (ValueError,RuntimeError,TypeError,sh.errors.GEOSException):
                    skipped += 1
        polygons = {}
        for i,poly in projected.items():
            try:
                polygons[i] = poly[0] if len(poly)==1 else sh.union_all(poly)
            except sh.errors.GEOSException:
                skipped += 1
        if not polygons:
            return finish("IDs matched but no usable polygons were found. Check polygon geometry and the source CRS. Use WGS84 longitude and latitude or supply an EPSG code.")
        windows = {'San Diego':(-117.68,32.45,-116.07,33.55),
                   'LA':(-118.99,33.60,-117.63,34.49),
                   'Bay Area':(-123.14,36.90,-121.18,38.64)}
        coverage = []
        for area in ('ca','nc'):
            ids = sorted(set(polygons) & groups[area])
            if not ids or len(ids)>12000:
                coverage.append(f"{area.upper()} has "+("more than 12,000 polygons. Filter the file." if ids else "no matched polygons."))
                continue
            xmin,ymin,xmax,ymax = sh.total_bounds([polygons[k] for k in ids])
            span = max((xmax-xmin)/568,(ymax-ymin)/368)
            if not (span>0 and math.isfinite(span)):
                continue
            cx,cy = (xmin+xmax)/2,(ymin+ymax)/2
            def xy(x,y):
                return 300+(x-cx)/span,200+(cy-y)/span
            def view(bounds):
                x0,y0,x1,y1 = bounds
                x,y = xy((x0+x1)/2,(y0+y1)/2)
                w = min(600,max((x1-x0)/span,1.5*(y1-y0)/span))
                h = w/1.5
                return ' '.join(f"{v:.3f}" for v in (max(0,min(600-w,x-w/2)),max(0,min(400-h,y-h/2)),w,h))
            # Keep topology and holes. Reject an oversized result rather than
            # dropping smaller PSAPs or basing accuracy on case counts.
            for tolerance in ((.065,.15,.3,.6) if area=='ca' else (.16,.35,.7,1.4)):
                shapes,size = [],0
                for i in ids:
                    g = polygons[i].simplify(span*tolerance,preserve_topology=True)
                    p = list(parts(g))
                    if not p:
                        continue
                    marker = max(p,key=lambda obj:obj.area).representative_point()
                    x,y = xy(marker.x,marker.y)
                    rings = []
                    for poly in p:
                        for ring in (poly.exterior,*poly.interiors):
                            points = [xy(a,b) for a,b in list(ring.coords)[:-1]]
                            rings.append('M'+' '.join(f"{u:.3f},{v:.3f}" for u,v in points)+'Z')
                    path_d = ''.join(rings)
                    size += len(path_d)
                    if size>2500000:
                        break
                    shapes.append(dict(id=i,path=path_d,x=round(x,3),y=round(y,3)))
                if size<=2500000:
                    result[area] = shapes
                    break
            if not result[area]:
                coverage.append(f"{area.upper()} geometry exceeded the offline size limit. Simplify the source polygons.")
                continue
            if area=='ca':
                for name,box in windows.items():
                    bounds = transform('EPSG:4326').transform_bounds(*box)
                    region = sh.box(*bounds)
                    if any(polygons[i].intersects(region) for i in ids):
                        result['views'][name] = view(bounds)
            coverage.append(f"{area.upper()} {len(result[area]):,}/{len(groups[area]):,} eligible PSAPs mapped.")
    finally:
        network.set_network_enabled(online)
    if skipped:
        coverage.append(f"{skipped:,} unsupported or invalid shapes skipped.")
    coverage.append("Polygons show recorded destination areas. Markers are inside the polygons and do not locate callers or facilities.")
    return finish(' '.join(coverage))




def samecell33(db,args):
    """Repeat V32's P2_SUCCESS screen, pooling all groups once per episode."""
    vals = db.execute("""
        WITH controls AS (
            SELECT DISTINCT period,ps,dy,block6,band FROM eligible
            WHERE seqno=1 AND p2=1
        ), selected AS (
            SELECT e.gid,e.move_kind='Same cell' stayed, e.next_p2
            FROM eligible e SEMI JOIN controls USING(period,ps,dy,block6,band)
            WHERE e.seqno=1 AND e.p2=0 AND e.lag_s<=120 AND e.cell NOT IN ('0','-1')
        ), pairs AS (
            SELECT s.stayed,CASE WHEN s.next_p2='P2=0' THEN 0 WHEN s.next_p2='P2=1' THEN 1 END outcome
            FROM selected s JOIN ordered_index g USING(gid) WHERE g.nc NOT IN ('0','-1')
        )
        SELECT count(outcome) FILTER(WHERE stayed),countif(stayed AND outcome=0),
               count(outcome) FILTER(WHERE NOT stayed),countif(NOT stayed AND outcome=0),
               countif(outcome IS NULL),count(*) FROM pairs
    """).fetchone()
    keys = ('same_n','same_zero','changed_n','changed_zero','unreadable','total')
    out = {k:int(x or 0) for k,x in zip(keys,vals)}
    if out['same_n']+out['changed_n']+out['unreadable']!=out['total']:
        raise ValueError('The P2_SUCCESS retry groups failed to reconcile.')
    return out


# -------- snapshot --------
# Previous observations. None of these are injected into a new SQL calculation.
AGENCIES33={'60730006':'CHP Border · San Diego','60730023':'CHP Border · Oceanside',
            '60950014':'CHP Golden Gate','60370040':'LASD Santa Clarita','60850001':'Sunnyvale DPS'}
MARKETS33=['SAN DIEGO','LA CORE','SF SOUTH','SF NORTH']
def history33():
    def vr(n,r,s=None,y=None,k=None,**kw):
        return dict(traffic=n,repeat=r,sr=s,rna=y,retries=k,**kw)
    def period(n,y,a,b,days):
        return vr(n,y,early_n=a,early_y=b,later_n=n-a,later_y=y-b,days=days)
    def m(n,k,c,z,z3=None,z4=None,days=None):
        return dict(n=n,known=k,c3002=c,zero=z,z3002=z3,z4225=z4,days=days)
    def legs(x,y,a,b):
        return dict(ss=x,ss_answer=y,sp=a,sp_answer=b)
    def burst(st,ps,site,n,s,c,r,u,b):
        return dict(stamp=st,psap=ps,site=site,named=n,sr_retries=s,mapped=s,at_site=s,
                    cells=c,repeat=r,usual=u,support=b)
    d=dict(mode='snapshot',start=START,split=SPLIT,stop=STOP,linked=4357195,scope=5522107,
        overall=vr(3946217,1281,3362,2886,1941,answers=477,unknown=179),
        ca=vr(423011,1258,2799,2790,1902),rest=vr(3523206,23,563,96,39),
        early=vr(2947879,981,2494,2188,1484),later=vr(998338,300,868,698,457),
        legs=dict(all=legs(1243,2,507,475),same=legs(532,1,203,190),changed_all=legs(196,0,79,77),
                  changed_hosts=legs(338,0,130,124),same_hosts=legs(58,1,23,21)),
        markets=dict(zip(MARKETS33,[period(40435,402,29929,269,40),period(101524,326,75199,262,39),
                                    period(57646,242,42717,184,39),period(42054,232,31280,198,37)])),
        psaps={'60730006':dict(period(4775,142,3505,106,30),devices=141),
               '60730005':dict(traffic=13429,repeat=94,days=30),
               '60730023':period(1246,66,867,24,15),'60730003':period(7504,37,5525,14,13),
               '60950014':dict(traffic=3061,repeat=68,days=26)},
        market_psaps={'SF NORTH|60950014':vr(1746,39),'SF SOUTH|60950014':vr(1315,29)},
        pairs={'13962|60730006':period(241,13,170,8,8),'136869|60730006':period(104,9,63,2,4),
               '14027|60730023':period(86,29,25,0,1),'14027|60730003':period(16,7,1,0,1),
               '13311|60850001':period(92,22,37,1,2)},
        cell_psaps={'310410080728584|60730006':period(24,6,13,3,4)},
        sites={'14027':vr(108,36,57,57,45,devices=36,days=1)},
        sd_without=dict(early_y=269,early_n=29903,later_y=97,later_n=10430),
        persistent_without=vr(4430,120),pools={'M-SW-E':vr(452610,1228,k=1855)},
        coverage={key:dict(traffic=n,repeat=y) for key,n,y in [('market',3946214,1281),
            ('site',3904938,1268),('state',3946073,1281),('psap',3946210,1281),('esroute',3467598,18)]},
        sig=dict(e486=2664,match=2158,match_retry=1549,match_repeat=1022,other=728,other_retry=392,
                 other_repeat=259,pr_rna=241014,pr_match=0,e_known=2886),
        overlap=dict(known=1265,first3002=0,first4225=171,ans_known=475,ans4225=39,
                     inc_retries=215,inc_focus=0,inc_pool_unknown=0,inc_repeat=145),
        mme={'total':dict(baseline=m(425144,419593,11,2141,10,1792,19),
                          incident=dict(m(89394,89393,374,834,280,485,4),band=372,timed=374),
                          follow=m(46059,None,96,317,days=2)),
             'M-NC-E':dict(baseline=m(182027,179664,4,899,3,770,19),incident=m(38222,38222,171,367,128,210,4)),
             'M-NC-N':dict(baseline=m(243117,239929,7,1242,7,1022,19),incident=m(51172,51171,203,467,152,275,4))},
        nc_states=[['M-NC-E','IL',63,14006],['M-NC-E','TN',37,8136],['M-NC-E','IN',35,6373],
                   ['M-NC-N','MI',47,10407],['M-NC-N','OH',43,11590],['M-NC-N','MO',37,9743]],
        mme_daily=[],mme_psaps={'180970008':dict(baseline=m(8596,8495,0,45),incident=m(1752,1752,12,39)),
                                 '390350010':dict(baseline=m(7174,7073,0,53),incident=m(1547,1547,9,21))},
        cell=dict(same_n=39,same_zero=29,changed_n=39,changed_zero=3,unreadable=37,total=115),
        extra=dict(cross_site=[['00:15',10,10,8,8,2],['00:30',32,32,26,26,6]],daily=[],hours=[],timeline=[],mapmetrics={'ca':{},'nc':{}},
            timing={'3002':dict(timed=374,band=372,median=35.15,p95=None),'2001':dict(median=27.1,p95=28.7)},
            bursts=[burst('2026-12-17 00:30','60730023','14027',34,26,8,21,1,15),
                    burst('2026-12-13 18:45','60850001','13311',36,24,7,21,0,11),
                    burst('2026-11-27 21:30','60370040','283626',22,11,2,7,0,53)],
            ordinary_hour=dict(sr=3,total=362)),
        windows=[['Dec 17 · 00:30','45/45','4/4'],['Dec 13 · 18:45','26/26','2/2'],
                 ['Dec 09 · 20:00','11/11','3/3'],['Dec 17 · 00:15','13/13','1/1'],
                 ['Nov 21 · 22:00','11/11','3/3'],['Nov 27 · 21:30','14/14','2/3']],
        maps={'note':'Regional view from the supplied aggregates. Local PSAP polygons load on a master-data run.',
                       'ca':[],'nc':[],'names':{},'views':{}})
    return d



# -------- archive --------
def archived_mme33(path,d):
    """Read only numeric title text from V32's two daily SVG charts. Never copy source markup."""
    from html.parser import HTMLParser
    class Titles(HTMLParser):
        def __init__(self):
            super().__init__()
            self.metric=None
            self.in_title=False
            self.points={}
        def handle_starttag(self,tag,attrs):
            if tag=='svg':
                self.metric={'Daily P2_LOCATE = 0 rates for each pool':'zero',
                    'Daily first result 3002 rates for each pool':'c3002'}.get(dict(attrs).get('aria-label'))
            if tag=='title' and self.metric:self.in_title=True
        def handle_endtag(self,tag):
            if tag=='svg':self.metric=None
            if tag in ('svg','title'):self.in_title=False
        def handle_data(self,data):
            if not self.in_title or not self.metric:return
            m=re.search(r'^(M-NC-[EN])[^0-9]+(2026-\d\d-\d\d)[^0-9]+([\d,]+)/([\d,]+)',data.strip())
            if not m:return
            pool,day,y,n=m.groups()
            y,n=int(y.replace(',','')),int(n.replace(',',''))
            if not START<=day<STOP or not 0<=y<=n or n==0:raise Input31('V32 chart counts or dates are outside the historical review.')
            date.fromisoformat(day)
            record=self.points.setdefault((day,pool),dict(date=day,pool=pool,n=n,zero=None,c3002=None,known=0))
            if record['n']!=n or record[self.metric] not in (None,y):
                raise Input31('Conflicting daily points in V32. Supply the matching original file.')
            record[self.metric]=y
            if self.metric=='c3002':record['known']=n
    parser=Titles()
    with path.open(encoding='utf-8-sig') as src:
        for chunk in iter(lambda:src.read(131072),''):parser.feed(chunk)
        parser.close()
    pts=list(parser.points.values())
    if not pts or any(row['zero'] is None for row in pts):
        raise Input31('Expected the V32 daily P2_LOCATE chart. Use --snapshot without --v32-html for the period plot.')
    for pool in FOCUS:
        for name,lo,hi in [('baseline',BASE_FROM,BASE_UNTIL),('incident',INC_FROM,INC_UNTIL)]:
            rows0=[z for z in pts if z['pool']==pool and lo<=z['date']<hi and
                   (name=='incident' or 1<=date.fromisoformat(z['date']).weekday()<=4)]
            ref=d['mme'][pool][name]
            if any(sum(r[key] for r in rows0)!=ref[key] for key in ('n','zero')) or sum(r['c3002'] or 0 for r in rows0)>ref['c3002']:
                raise Input31('The V32 chart does not reconcile with the original review. Use --data-dir for a new calculation.')
    d['mme_daily']=sorted(pts,key=lambda z:(z['date'],z['pool']))
    print('Imported V32 daily points after checking both pools against the historical periods.')




# -------- ui --------
# The report is fully self-contained. No telemetry, map tiles, remote fonts or third-party JS.
STYLE33="""<style>
:root{--ink:#122d43;--muted:#50667a;--teal:#00756e;--hot:#b64527;--line:#d9e3e8;--navy:#102b40;--bg:#f3f6f7}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:16px/1.45 "Segoe UI",Arial,sans-serif;font-variant-numeric:tabular-nums}button,a,summary{cursor:pointer;font:inherit;color:inherit}button{background:none;border:0}a{text-decoration:none}button:focus-visible,a:focus-visible,summary:focus-visible,[tabindex]:focus-visible{outline:3px solid #dc9238;outline-offset:3px}
.wrap{max-width:1450px;padding:0 clamp(18px,4.7vw,82px);margin:auto}header{background:var(--navy);color:white}
.top,.mark,.tools,.foot,nav,.barrow,.legend,.mini,.navar,.key,.deckhead{display:flex;align-items:center;gap:12px}.top,.foot,.deckhead{justify-content:space-between}
.top{height:61px}.mark{font-weight:650;letter-spacing:.2px;font-size:17px}.mark svg{width:36px}.mark span{font-size:13px;font-weight:500;color:#bcddda;border-left:1px solid #496479;padding-left:13px}.tools button,.tools a{font-size:13px;padding:7px 11px;border-radius:6px;color:#fff}.tools button:hover,.tools a:hover{background:#294861}.tools .primary{background:#d2f2ed;color:#104d4f;font-weight:bold}.tools .primary:hover{background:#a8ede1}
.navbar{background:white;border-bottom:1px solid var(--line)}nav{gap:clamp(18px,3.3vw,56px);overflow-x:auto;scrollbar-width:thin}nav a{padding:14px 0 12px;border-bottom:3px solid transparent;color:#506576;white-space:nowrap;font-size:15px;font-weight:600}nav a span{color:#778b9a;font-size:12px;margin-right:8px}nav [aria-current=true]{color:var(--teal);border-color:var(--teal)}nav a:hover{color:var(--teal)}
article{padding:clamp(20px,3vh,42px) 0 0}.label,.eyebrow,.caption,.topic{font-weight:700;font-size:11px;letter-spacing:1.65px;text-transform:uppercase;color:var(--teal)}.caption{color:var(--muted);letter-spacing:1px}h1,h2,h3,p{margin:0}h1{font-size:clamp(26px,2.8vw,44px);letter-spacing:-.037em;line-height:1.12;margin:7px 0 10px}h2{font-size:clamp(18px,1.45vw,23px);letter-spacing:-.025em;line-height:1.22;margin:0 0 12px}h3{font-size:16px;line-height:1.28;margin:0 0 6px}.deckhead{align-items:baseline}.sub{font-size:clamp(15px,1.2vw,19px);color:var(--muted);max-width:1100px;margin-bottom:18px}
.grid{display:grid;grid-template-columns:1.13fr 1fr;gap:18px;align-items:stretch}.grid>*{min-width:0}.box,.controls{background:#fff;border:1px solid var(--line);border-radius:12px;padding:clamp(16px,1.7vw,27px);box-shadow:0 2px 3px #0a395003}.box>p+p{margin-top:10px}
.kpis{display:grid;grid-template-columns:repeat(3,1fr);border:1px solid var(--line);border-radius:11px;padding:16px 0;margin-bottom:17px;background:#fff}.kpis>div{padding:0 clamp(14px,2vw,35px)}.kpis>div+div{border-left:1px solid var(--line)}.kpis b{display:block;font-size:clamp(25px,2.3vw,37px);line-height:1.08;letter-spacing:-.035em}.kpis small{font-size:14px;display:block;margin-top:5px;color:var(--muted)}.kpis>div:nth-child(2) b{color:var(--teal)}
.small,.note,.hint,figcaption{font-size:14px;line-height:1.48;color:var(--muted)}.hint{font-size:13px}.note{margin-top:13px}.lead{font-size:clamp(16px,1.25vw,19px);line-height:1.42;margin:12px 0}.callout{margin-top:16px;border-radius:8px;background:#e0efed;padding:13px 18px;display:flex;align-items:baseline;gap:20px;color:#1e4850;font-size:15px}.callout b{color:#075d57;flex-shrink:0}.accent{color:var(--teal)}.hot{color:var(--hot)}
.switch{display:flex;gap:4px;flex-wrap:wrap;align-items:center;margin:0 0 16px}.switch button,.mini button,.navar a{background:white;border:1px solid #cfdae0;padding:7px 13px;border-radius:6px;font-size:14px;font-weight:600}.switch button:hover,.navar a:hover,.mini button:hover{border-color:var(--teal);color:var(--teal)}.switch button[aria-pressed=true]{color:white;background:#15645f;border-color:#15645f}.tabs[hidden],article[hidden],[hidden]{display:none!important}
.wide{overflow-x:auto;margin:6px 0 8px}table{width:100%;border-spacing:0;font-size:clamp(13px,1.07vw,16px);line-height:1.37}th,td{padding:10px 9px;text-align:right;border-bottom:1px solid #e6ecef;vertical-align:middle}th{font-weight:600;font-size:.9em;color:#4e6576;background:#eff4f6}th:first-child,td:first-child{text-align:left}td:first-child{font-weight:600}td{overflow-wrap:normal}tr:last-child td{border-bottom:none}tbody tr:hover{background:#f1f9f7}th:first-child{border-radius:5px 0 0 5px}th:last-child{border-radius:0 5px 5px 0}.tight td,.tight th{padding:8px}.overview .box{min-height:250px}
.meter{height:16px;border-radius:4px;background:#edf1f3;overflow:hidden;display:flex}.meter i{display:block;height:100%}.barrow{margin:14px 0 6px;justify-content:space-between}.barrow b{font-size:16px}.barrow strong{font-size:20px}.barrow span{font-size:14px;color:var(--muted);margin-left:auto}.swatch{display:inline-block;width:10px;height:10px;border-radius:3px;margin-right:6px}.legend{font-size:13px;color:var(--muted);gap:16px;flex-wrap:wrap;margin:9px 0}.plot svg,svg.region{display:block;width:100%;height:auto;max-height:340px}.plot text,.region text{font-family:"Segoe UI",Arial,sans-serif}.mini{gap:5px;flex-wrap:wrap}.mini button{font-size:12px;padding:6px 10px}
.region{background:#f0f6f7;border-radius:8px;touch-action:pan-y}.region.hotmap{touch-action:none;cursor:grab}.region.hotmap:active{cursor:grabbing}.region path[data-info]:hover{stroke:#da5c33;stroke-width:2px;fill:#ffdd99}.readout{font-size:13px;font-weight:600;min-height:24px;margin-top:5px;color:#175e5c}
.foot{border-top:1px solid var(--line);margin:22px 0;padding-top:13px;font-size:13px;color:var(--muted)}.navar a{padding:6px 14px;color:#154861}.notes{max-width:740px;width:92%;max-height:87vh;overflow:auto;border:none;border-radius:14px;box-shadow:0 16px 80px #102b4030;padding:26px;color:var(--ink)}dialog::backdrop{background:#0f263e88}dialog p{margin:12px 0}dialog .close{float:right;font-size:23px;border-radius:6px;background:#edf4f6;width:36px;height:36px}details{margin:14px 0 0;color:var(--muted);font-size:14px}summary{font-weight:600;color:var(--teal);padding:3px 0}details p{margin-top:8px}
.summaryline{font-size:17px;margin:8px 0 16px}
@media(max-height:810px) and (min-width:960px){.top{height:49px}nav a{padding:10px 0 9px}article{padding-top:17px}.box{padding:17px 20px}.sub{margin-bottom:12px}.foot{margin:14px 0;padding-top:10px}.callout{margin-top:12px;padding:10px 15px}.switch{margin-bottom:12px}.kpis{padding:12px 0;margin-bottom:12px}.note{margin-top:8px}.barrow{margin:9px 0 5px}h1{font-size:32px}td,th{padding:8px}.region,.plot svg,svg.region{max-height:275px}}
@media(max-width:950px){.wrap{padding:0 18px}.grid{grid-template-columns:1fr}.grid{gap:12px}.mark span,.tools .notmobile{display:none}.kpis{grid-template-columns:repeat(3,minmax(0,1fr))}.kpis small{font-size:13px}nav{gap:23px}.foot{flex-wrap:wrap}.callout{display:block}.callout b{display:block;margin-bottom:3px}.caption{font-size:10px}.tools{gap:3px}.top{height:55px}.mini button{padding:7px}.small{font-size:14px}}
@media(max-width:600px){.top .mark{font-size:15px;gap:7px}.mark svg{width:24px}.tools button,.tools a{font-size:12px;padding:6px 7px}.caption{display:none}.wrap{padding:0 13px}.kpis>div{padding:0 9px}.kpis b{font-size:21px}.kpis small{font-size:12px}.switch button,.barrow span{font-size:12px}.foot{justify-content:center}.box{padding:15px 12px;overflow-wrap:anywhere}table{min-width:300px;overflow-wrap:normal}td,th,.tight td,.tight th{padding:7px 5px}h1{font-size:28px}.sub{font-size:15px}.navar{gap:8px}.mark{white-space:nowrap}.region{height:auto}}
.readable td,.readable th,.notes td,.notes th{text-align:left;vertical-align:top}.readable td:first-child{min-width:135px}.readable td:first-child{color:#055b53}
@media(min-width:951px) and (max-height:810px){.box h2{margin-bottom:9px}.foot{margin:10px 0 4px}.sub{max-width:100%}.kpis{padding:10px 0}.grid .box{padding:15px 18px}}
@media(max-width:600px){.readable td:first-child{min-width:88px}}

@media(max-width:1050px){}@media(max-height:810px) and (min-width:951px){details{margin-top:8px}}
@page{size:landscape;margin:9mm}@media print{*{print-color-adjust:exact}body{background:white}.wrap{padding:0}header,.navbar,.foot,.switch,.tools,.mini,dialog,details:not([open]){display:none!important}article,article[hidden]{display:block!important;break-after:page;padding-top:0}article:last-child{break-after:auto}.box,.kpis{break-inside:avoid;box-shadow:none;padding:13px}.grid{display:grid;grid-template-columns:1fr 1fr}.plot svg,svg.region{max-height:270px}td,th{font-size:12px;padding:7px}h1{font-size:27px}.sub{font-size:15px}.callout{font-size:14px}.kpis>div b{font-size:22px}.small,.note{font-size:13px}}
</style>"""
SCRIPT33="""<script>
(()=>{'use strict';
const all=(s,root=document)=>Array.from(root.querySelectorAll(s)),one=(s,root=document)=>root.querySelector(s),pages=all('article'),links=all('nav a');
let index=0;
function show(){
 let page=pages.find(a=>a.id===location.hash.slice(1))||document.getElementById(document.body.dataset.open)||pages[0];
 index=pages.indexOf(page);pages.forEach(p=>p.hidden=p!==page);links.forEach((a,i)=>a.setAttribute('aria-current',i===index));
 links[index].scrollIntoView({block:'nearest',inline:'nearest'});one('#back').href='#'+pages[(index+4)%5].id;one('#next').href='#'+pages[(index+1)%5].id;
 one('#next').textContent=index===4?'Start again':'Next →';one('#count').textContent=(index+1)+' / 5';window.scrollTo(0,0);
}
addEventListener('hashchange',show);show();
all('.switch').forEach(group=>{const bs=all('button',group);bs.forEach(b=>b.onclick=()=>{for(const a of bs){a.setAttribute('aria-pressed',b===a);document.getElementById(a.getAttribute('aria-controls')).hidden=b!==a}})});
all('[data-dialog]').forEach(b=>b.onclick=()=>document.getElementById(b.dataset.dialog==='notes'?'notes-'+pages[index].id:b.dataset.dialog).showModal());
all('dialog').forEach(e=>{one('.close',e).onclick=()=>e.close();e.onclick=ev=>{if(ev.target===e&&ev.clientX<e.getBoundingClientRect().left)e.close()}});
one('#present').onclick=async()=>{try{if(document.fullscreenElement){await document.exitFullscreen();return}
 all('article > div > .switch').forEach(g=>one('button',g).click());all('details[open]').forEach(e=>e.open=false);
 location.hash='retries';show();if(document.documentElement.requestFullscreen)await document.documentElement.requestFullscreen()}catch(e){}};
 document.addEventListener('fullscreenchange',()=>one('#present').textContent=document.fullscreenElement?'Exit':'Present');
addEventListener('keydown',e=>{if(e.altKey||e.ctrlKey||e.metaKey||one('dialog[open]')||e.target.matches('input,select,textarea'))return;
 if(['ArrowLeft','ArrowRight','Home','End'].includes(e.key)){e.preventDefault();const j=e.key==='ArrowLeft'?index-1:e.key==='ArrowRight'?index+1:e.key==='Home'?0:4;if(pages[j])location.hash=pages[j].id}
 if(e.key.toLowerCase()==='n')one('#notes-'+pages[index].id).showModal()});
all('[data-map]').forEach(el=>{
 const s=one('svg.region',el),read=one('.readout',el),init=s.getAttribute('viewBox').split(' ').map(Number);
 let v=init.slice(),drag=null;
 const update=()=>{s.setAttribute('viewBox',v.join(' '));all('g[data-pin]',s).forEach(g=>g.setAttribute('transform',g.dataset.pin+' scale('+(v[2]/init[2])+')'))};
 all('button[data-zoom]',el).forEach(b=>b.onclick=()=>{let op=b.dataset.zoom;
 if(op==='reset')v=init.slice();else if(op==='+'||op==='-'){let scale=op==='+'?.65:1/.65;if((scale<1&&v[2]<.6)||(scale>1&&v[2]>init[2]*2))return;v=[v[0]+v[2]*(1-scale)/2,v[1]+v[3]*(1-scale)/2,v[2]*scale,v[3]*scale]}else v=op.split(' ').map(Number);update()});
 s.addEventListener('pointerdown',e=>{if(e.button!==0)return;let m=s.getScreenCTM();if(!m)return;drag=[e.clientX,e.clientY,v[0],v[1],m.a];s.setPointerCapture(e.pointerId)});
 s.onpointermove=e=>{if(drag){v[0]=drag[2]-(e.clientX-drag[0])/drag[4];v[1]=drag[3]-(e.clientY-drag[1])/drag[4];update()}};
 s.onpointerup=s.onpointercancel=s.onlostpointercapture=()=>drag=null;
 all('[data-info]',s).forEach(p=>{p.onpointerenter=p.onfocus=p.onclick=()=>{read.textContent=p.dataset.info}});
});
})();</script>"""




# -------- views --------
def esc(v): return escape(str(v),quote=True)
def num(v): return f'{v:,}' if v is not None else '—'
def ratio(n,d): return n/d if d and n is not None else None
def pc(n,d,k=2):
    return f'{n/d:.{k}%}' if d and n is not None else '—'
def frac33(n,d,k=2):
    return f'{n:,}/{d:,} ({pc(n,d,k)})' if d and n is not None else '—'
def badge(t):return '<div class="topic">'+esc(t)+'</div>'
def box(t,s):return '<div class="box"><h2>'+esc(t)+'</h2>'+s+'</div>'
def grid(a,b):return '<div class="grid">'+a+b+'</div>'
def note(t):return '<p class="note">'+esc(t)+'</p>'
def lead(t):return '<p class="lead">'+esc(t)+'</p>'
def call(a,b):return '<div class="callout"><b>'+esc(a)+'</b><span>'+esc(b)+'</span></div>'
def details(a,b):return '<details><summary>'+esc(a)+'</summary>'+b+'</details>'
def stats(*pairs):
    return '<div class="kpis">'+''.join('<div><b>'+esc(v)+'</b><small>'+esc(name)+'</small></div>' for v,name in pairs)+'</div>'
def panels(prefix,choices):
    bar='<div class="switch" aria-label="View options">'
    content=''
    for i,(title,t) in enumerate(choices):
        if t is None: continue
        panel_id=prefix+str(i)
        bar+=f'<button aria-controls="{panel_id}" aria-pressed="{str(not i).lower()}">{esc(title)}</button>'
        content+=f'<section class="tabs" id="{panel_id}"'+(' hidden' if i else '')+'>'+t+'</section>'
    return '<div>'+bar+'</div><div>'+content+'</div></div>'
def dialog33(key,title,s):
    return f'<dialog class="notes" id="{key}"><button class="close" aria-label="Close">×</button><h2>{esc(title)}</h2>{s}</dialog>'
def slide33(d,key,k,label,title,summary,body,speaker):
    origin="V32 evidence" if d['mode']=='snapshot' else ("Saved aggregates" if d.get('cached') else "Local calculation")
    f=date.fromisoformat(d['start']);end=date.fromisoformat(d['stop'])-timedelta(days=1)
    return (f'<article id="{key}"'+(' hidden' if key!='retries' else '')+'><div class="deckhead"><div class="eyebrow">'+esc(f'0{k} / {label}')+
        f'</div><div class="caption">{esc(origin)} · {f:%b %d} – {end:%b %d, %Y} UTC</div></div><h1>{esc(title)}</h1><p class="sub">{esc(summary)}</p>'+body+
        '</article>'+dialog33('notes-'+key,'Presenter notes · '+label,''.join('<p>'+esc(t)+'</p>' for t in speaker)))
def bar(label,n,total,color='#007970',k=2,ceiling=1):
    f=ratio(n,total)
    width=100*min(1,(f or 0)/ceiling)
    parts=f'{num(n)} / {num(total)}' if total else 'No observations'
    return f'<div class="barrow"><b>{esc(label)}</b><span>{parts}</span><strong style="color:{color}">{pc(n,total,k)}</strong></div><div class="meter"><i style="background:{color};width:{width:.5f}%"></i></div>'
def key33(labels):
    return '<div class="legend">'+''.join(f'<span><i class="swatch" style="background:{c}"></i>{esc(k)}</span>' for k,c in labels)+'</div>'
C33=['#007c76','#c0532c','#446aa5','#8b5796']
def lines33(labels,series,percent=False,interval=None,barplot=False,precision=2):
    """SVG series values are percentages (0..100) or counts. None gives a visible gap."""
    ys=[y for _,values in series for y in values if y is not None]
    if not labels or not ys:return note('No covered observations for this chart.')
    w,h=700,270
    left,right,top,bot=70,669,16,226
    peak=max(ys)
    unit=10**math.floor(math.log10(peak/4)) if peak else 1
    if not percent:unit=max(1,unit)
    step=max(1,math.ceil(peak/(4*unit)))*unit
    maxy=4*step
    def y(v):return bot-(bot-top)*v/maxy
    width=(right-left)/max(1,len(labels) if barplot else len(labels)-1)
    def x(j):return left+width*(j+(.5 if barplot else 0))
    def label(n):return f'{n:.{precision}f}%' if percent else num(n)
    svg=f'<div class="plot"><svg role="img" aria-label="{esc(" and ".join(k for k,_ in series))}" viewBox="0 0 {w} {h}" font-size="14" fill="#516676">'
    if interval:
        rng=[j for j,t in enumerate(labels) if interval[0]<=j<=interval[1]]
        if rng:svg+=f'<rect x="{max(left,x(rng[0])-width*.48)}" y="{top}" width="{min(right,x(rng[-1])+width*.48)-max(left,x(rng[0])-width*.48)}" height="{bot-top}" fill="#fdf0df"/>'
    for j in range(5):
        yy=y(step*j)
        tick=f'{step*j:.{max(0,-math.floor(math.log10(step)))}f}'+('%' if percent else '')
        svg+=f'<path d="M{left} {yy}H{right}" stroke="#d9e4e7"/><text x="60" y="{yy+5}" text-anchor="end">{tick}</text>'
    for j in sorted({round(i*(len(labels)-1)/min(6,max(1,len(labels)-1))) for i in range(min(7,len(labels)))}):
        svg+=f'<text x="{x(j)}" y="250" text-anchor="middle">{esc(labels[j])}</text>'
    for i,(name,values) in enumerate(series):
        c=C33[i%4];prev=None
        for j,value in enumerate(values):
            if value is None:prev=None;continue
            u,v=x(j),y(value)
            tag=f'<title>{esc(name)} · {esc(labels[j])} · {label(value)}</title>'
            if barplot:
                bw=width*.76/len(series)
                svg+=f'<rect x="{u-width*.38+i*bw}" y="{v}" width="{max(.1,bw-1)}" height="{bot-v}" fill="{c}" rx="1">{tag}</rect>'
            else:
                if prev:svg+=f'<path d="M{prev[0]} {prev[1]}L{u} {v}" fill="none" stroke="{c}" stroke-width="2.7"/>'
                svg+=f'<circle cx="{u}" cy="{v}" r="3.2" fill="{c}">{tag}</circle>'
                prev=(u,v)
    return key33([(n,C33[i%4]) for i,(n,_) in enumerate(series)])+svg+'</svg></div>'
def times33(d,mode):
    data=d['mme_daily'] if mode!='market' else d['extra']['daily']
    if not data:return ''
    start=date.fromisoformat(min(x['date'] for x in data))
    end=date.fromisoformat(max(x['date'] for x in data))
    dates=[start+timedelta(days=j) for j in range((end-start).days+1)]
    field='pool' if mode!='market' else 'market'
    lookup={(r['date'],r[field]):r for r in data}
    def point(t,p):
        row=lookup.get((str(t),p))
        if not row:return None
        if mode=='market':return row['sr']
        value=ratio(row['zero'],row['n']) if mode=='p2' else ratio(row['c3002'],row['known'])
        return value*100 if value is not None else None
    series=[(p,[point(t,p) for t in dates]) for p in (MARKETS33 if field=='market' else FOCUS)]
    window=((date.fromisoformat(INC_FROM)-start).days,(date.fromisoformat(INC_UNTIL)-start).days-1)
    return lines33([t.strftime('%b %d') for t in dates],series,mode!='market',window if mode!='market' else None,precision=3)

def agency33(d,ps):
    return d['maps'].get('names',{}).get(ps) or AGENCIES33.get(ps,'')
def region33(d,area):
    """Offline state map. Dots refer to markets, never cell or dispatch coordinates."""
    ca=area=='ca'
    if ca:
        regions=['CA']; project=lambda lon,lat: (159+32*(lon+124.5),20+37*(42.05-lat))
        pts=[('SF NORTH',-122.46,38.12,11,136),('SF SOUTH',-122.02,37.37,18,228),
             ('LA CORE',-118.25,34.1,195,335),('SAN DIEGO',-117.15,32.84,454,355)]
    else:
        regions=['IA','WI','MN','MO','IL','IN','MI','OH','TN']
        project=lambda lon,lat:(36+(lon+98)*28,14+(50-lat)*24)
    shapes=''
    for st in regions:
        geom=''.join('M'+' '.join('%.1f,%.1f'%project(*pt) for pt in ring)+'Z' for ring in STATE_RINGS[st])
        shapes+=f'<path d="{geom}" fill="#c6dfdd" fill-rule="evenodd" stroke="#6f989c" stroke-width="1.1"/>'
    if ca:
        vals=d['markets'];peak=max(1,max(vals[k]['repeat'] for k in MARKETS33))
        for k,lon,lat,xt,yt in pts:
            x,y=project(lon,lat);n=vals[k]['repeat'];size=12*math.sqrt(n/peak) if n else 3
            edge=xt+(109 if xt<x else -8)
            shapes+=f'<path d="M{x} {y}L{edge} {yt}" fill="none" stroke="#547082" stroke-width="1.4"/><circle cx="{x}" cy="{y}" r="{size}" fill="#00756e" stroke="white" stroke-width="2"/><text x="{xt}" y="{yt-5}" font-weight="650" font-size="16">{k}</text><text x="{xt}" y="{yt+17}" font-size="18" font-weight="bold" fill="#00685f">{n:,}</text>'
        comment='Approximate market centers. Labels count repeat RNA cases. No site or caller coordinates are shown.'
    else:
        names={'ILLINOIS':'IL','TENNESSEE':'TN','INDIANA':'IN','OHIO':'OH','MISSOURI':'MO','MICHIGAN':'MI',
               'MINNESOTA':'MN','WISCONSIN':'WI','IOWA':'IA'}
        selected={}
        for pool,key,y,n in d['nc_states']:
            st=names.get(key,key)
            if n:selected[st]=selected.get(st,0)+y
        for st,xx,yy in [('IA',173,195),('MN',121,103),('WI',245,140),('MI',392,166),('MO',191,281),('IL',277,237),('IN',346,238),('OH',436,215),('TN',335,353)]:
            if st in selected:
                shapes+=f'<circle cx="{xx}" cy="{yy}" r="27" fill="#086963" stroke="white" stroke-width="2"/><text x="{xx}" y="{yy-4}" font-size="14" font-weight="bold" text-anchor="middle" fill="white">{st}</text><text x="{xx}" y="{yy+15}" font-size="17" text-anchor="middle" fill="white">{selected[st]:,}</text>'
            else:shapes+=f'<text x="{xx}" y="{yy}" font-size="16" fill="#567983" text-anchor="middle">{st}</text>'
        comment='Labels count first 3002 results in the listed pool and state rows. Unmarked states may have events. Outlines give geographic context only.'
    return '<svg class="region" role="img" aria-label="'+esc(comment)+'" viewBox="0 0 590 400" fill="#193b52">'+shapes+'</svg>'+note(comment)
def psap_panel33(d,area):
    """Polygons are optional and always linked by ID, never by a derived county prefix."""
    maps=d['maps'];shapes=maps.get(area,[]);metrics=d['extra']['mapmetrics'][area]
    if not shapes:return None
    ca=area=='ca';unit='SR per 1,000' if ca else '3002 per 1,000 known'
    colors=['#dce7eb','#9ed9d3','#4eaaa7','#06776f','#0c4c5e'];limits=[0,1,5,20] if ca else [0,2,5,10]
    ranking=sorted([s['id'] for s in shapes if s['id'] in metrics and metrics[s['id']][0]],key=lambda i:(-metrics[i][0],i))[:5]
    controls=[('−','-'),('+','+'),('Reset','reset')]+list(maps.get('views',{}).items() if ca else [])
    top='<div class="mini">'+''.join(f'<button data-zoom="{esc(v)}">{esc(k)}</button>' for k,v in controls)+'</div>'
    content=pins=''
    for f in shapes:
        key=f['id'];a,n=metrics[key];rate=1000*a/n if n else None
        if rate is None:continue
        color=colors[sum(rate>threshold for threshold in limits)]
        text=esc(f'{key} {agency33(d,key)} · {a:,}/{n:,} · {rate:.2f} {unit}')
        if not re.fullmatch(r'[MLZ0-9. ,+-]+',f['path']):continue
        content+=f'<path data-info="{text}" d="{f["path"]}" fill-rule="evenodd" fill="{color}" stroke="#fff" vector-effect="non-scaling-stroke" stroke-width=".7"><title>{text}</title></path>'
        if key in ranking:
            pos='translate(%.2f %.2f)'%(float(f['x']),float(f['y']))
            pins+=f'<g data-pin="{pos}" transform="{pos}" data-info="{text}" tabindex="0"><circle r="10" fill="#ad4222" stroke="white" stroke-width="1.5"/><text y="4" text-anchor="middle" fill="white" font-size="12" font-weight="bold">{ranking.index(key)+1}</text></g>'
    map_svg='<div data-map>'+top+'<svg role="img" aria-label="PSAP destination rates" viewBox="0 0 600 400" class="region hotmap">'+content+pins+'</svg><div class="readout">Select a polygon to see its counts. Drag to pan.</div></div>'
    labels=['0']+[f'≤{a}' for a in limits[1:]]+['>'+str(limits[-1])]
    rows_=[[f'{j+1}. {i} '+agency33(d,i),num(metrics[i][0]),num(metrics[i][1]),f'{1000*metrics[i][0]/metrics[i][1]:.2f}'] for j,i in enumerate(ranking)]
    return grid(box(unit+' by destination',map_svg+key33(list(zip(labels,colors)))),box('Leading mapped PSAPs by count',tbl(['PSAP','Events','Base','Per 1,000'],rows_)+note('CA uses named VoLTE calls from California. North Central uses known first results in the two pools, Dec 15–18.')+note(maps['note'])))

def first33(d):
    o=d['overall'];a=d['legs']['all'];k=d['sig'];c=d['ca']
    overview=stats((num(o['retries']),'Observed retries after initial SR RNA'),
                   (num(o['repeat']),'Retries marked RNA again'),
                   (pc(c['repeat'],o['repeat'],1),'Share of repeat cases from California'))
    def legrow(label,key):
        v=d['legs'][key]
        return [label,frac33(v['ss_answer'],v['ss'],2),frac33(v['sp_answer'],v['sp'],2)]
    compare=box('How often was the retry answered?',
        bar('SR → SR',a['ss_answer'],a['ss'],C33[1])+bar('SR → PR',a['sp_answer'],a['sp'])+
        note(f"{num(o['answers'])} answered across all retry legs. {num(o['unknown'])} outcomes were unknown. The bars show only the two named sequences."))
    same=box('Did the location explain the answer gap?',
        tbl(['Within each sequence','SR → SR answered','SR → PR answered'],[legrow('Same PSAP, cell and site','same'),legrow('All three changed','changed_all'),legrow('Same cell and PSAP, both hosts changed','changed_hosts')])+
        note('Hosts are E-CSCF and SBC. Rows can overlap.'))
    summary=overview+grid(compare,same)+call('Interpretation','Verify when IMS assigns the leg label. A busy route, a failed handoff and a label assigned after the outcome can produce similar records.')
    track=grid(box('From voice traffic to a repeat case',
        tbl(['Eligible group','Count','Share of prior step'],[[name,num(n),pc(n,den)] for name,n,den in [
            ('VoLTE with a named outcome',o['traffic'],None),('Initial SR',o['sr'],o['traffic']),
            ('Initial SR with RNA',o['rna'],o['sr']),('Observed retry',o['retries'],o['rna']),('RNA again',o['repeat'],o['retries'])]])+
        note('One case is an initial SR RNA followed by a retry also labeled RNA. The two attempts can use different services.')),
        box('Did repeat RNA increase?',
            tbl(['Period','SR RNA','Retry / SR RNA','RNA again / retry'],[[nm,num(z['rna']),pc(z['retries'],z['rna']),pc(z['repeat'],z['retries'])] for nm,z in [('Early',d['early']),('Later',d['later'])]])+
            note('Early ends before '+d['split']+'. The later period starts that day. Compare rates because the periods differ in length.')+
            lead('A rise in case count can come from more initial SR calls, a higher retry rate or more RNA on retry.')))
    sig=grid(box('Which signaling values accompany RNA?',
        tbl(['Initial RNA','Count','Share'],[['SR with E-CSCF 486',num(k['e486']) if k['e_known'] else '—',pc(k['e486'],o['rna']) if k['e_known'] else '—'],
             ['SR with full pattern',num(k['match']),pc(k['match'],o['rna'])],['PR with full pattern',num(k['pr_match']),pc(k['pr_match'],k['pr_rna'])]])+
        note('Full pattern uses registration 401 without 403 and P / E / AS / SBC slot pairs 0, ? / 486, 0 / 0, ? / −300, ?. A question mark indicates no parsed value.')),
        box('Does that pattern explain the second RNA?',
            tbl(['SR RNA','Retried','RNA again / retry'],[['Pattern present',pc(k['match_retry'],k['match']),pc(k['match_repeat'],k['match_retry'])],
              ['Other or incomplete',pc(k['other_retry'],k['other']),pc(k['other_repeat'],k['other_retry'])]])+
            note('Use all initial SR RNA as the base for 486. The full pattern can distinguish retry frequency while adding little information about the next outcome.')))
    sig+=call('Trace request','Check the responding hop, each attempt’s alerting and final responses, the MGCF handoff and downstream answer supervision. The export slot alone cannot establish a busy PSAP.')
    mgcf=grid(box('California MGCF · separate analysis',tbl(['Initial label','Calls','RNA','Answered'],[['E911_PR','474,449','7.8%','91.2%'],['E911_SR','4,971','99.9%','0.1%']])+
            note('Reported in the additional analysis. It used a broader call population and inferred geography from PSAP prefixes. These counts are separate from the V32 setup-state cohort.')),
        box('What must be confirmed?',lead('Did a primary route reach capacity, and did an alternate handoff then fail to connect?')+note('SR and PR are literal export labels. Confirm their routing meaning and assignment time with IMS engineering. Check for an answered downstream call recorded as RNA upstream.')))
    if d['mode']=='live':
        mgcf+=details('Local comparison using the V32 cohort',tbl(['California · MGCF provider','Calls','RNA','Answered'],d['mgcf'])+note('California setup state, eligible named VoLTE calls, recorded MGCF provider. Different scope from the earlier query.'))
    body=panels('voice',[('Answer rates',summary),('Call population',track),('Signaling',sig),('MGCF comparison',mgcf),('Sensitivity checks',stress33(d))])
    title='Retries marked PR were answered far more often' if d['mode']=='snapshot' else 'What happened after an unanswered SR call?'
    return slide33(d,'retries',1,'E911 voice',title,
       'After an initial SR call marked ring no answer (RNA), we follow the device’s next attempt within 120 seconds. SR and PR are IMS leg labels.',body,
       ['Begin with the answer rates. A retry labeled PR was much more likely to be marked answered in the previous review. Even keeping the site and destination fixed left a large gap.',
        'The recorded leg may reflect a decision made after an earlier failure. Ask when TERM_LEG was assigned and whether CLASSIFICATION uses the same signaling inputs. Neither label proves that the destination received a call.',
        'The MGCF comparison is a separate historical query. Do not mix its raw call volume with the initial-episode population.'])
def geography33(d):
    data=d['markets'];m=d['coverage']['market'];ca=d['ca'];rest=d['rest'];cov=d['coverage']['state']
    four=[data[k] for k in MARKETS33]
    counts=sum(x['repeat'] for x in four);total=sum(x['traffic'] for x in four)
    def mrow(name,row):
        a=ratio(row['repeat'],m['repeat']);b=ratio(row['traffic'],m['traffic'])
        return [name,num(row['repeat']),pc(row['early_y'],row['early_n']),pc(row['later_y'],row['later_n']),f'{a/b:.1f}×' if a is not None and b else '—']
    region=grid(box('Repeat RNA by setup market',region33(d,'ca')),
        box('Where cases outweigh traffic',tbl(['Market','Cases','Early','Later','Lift'],[mrow(k,v) for k,v in zip(['San Diego','LA Core','SF South','SF North'],four)])+
            note('Early and later rates divide repeat RNA cases by eligible VoLTE traffic in that market. Lift compares each market’s share of cases with its share of mapped traffic.')+
            lead(f"California accounts for {pc(ca['repeat'],cov['repeat'],1)} of state-mapped cases and {pc(ca['traffic'],cov['traffic'],1)} of mapped traffic.")))
    state=grid(box('At which step does California differ?',
            tbl(['Share within each step','California','All remaining'],[[lab,pc(ca[n],ca[base],places),pc(rest[n],rest[base],places)] for lab,n,base,places in [
             ('SR / eligible calls','sr','traffic',3),('RNA / SR','rna','sr',2),('Retry / SR RNA','retries','rna',2),('RNA again / retries','repeat','retries',2)]])+
            note('The remainder includes calls with missing state. Small comparison groups can make percentages unstable.')),
          box('Where to look first',lead(f"California had {num(ca['rna'])} RNA labels among {num(ca['sr'])} initial SR calls. The comparison group had {num(rest['rna'])} among {num(rest['sr'])}.")+
            note(f"Only {num(rest['retries'])} retries in the remaining records feed the last step. Compare how SR is selected and recorded before attributing the case share to retry performance.")))
    geo_choices=[('Market map',region),('California vs. rest',state)]
    if d['mode']=='live':
        geo_choices.append(('Daily & hourly',grid(box('Initial SR by market · UTC day',times33(d,'market')+note('Daily counts use the four listed setup markets. Unobserved market-days leave gaps.')),
              box('Initial SR by Pacific hour',lines33([str(r['hour']).zfill(2) for r in d['extra']['hours']],[('SR attempts',[r['sr'] if r['total'] else None for r in d['extra']['hours']])],barplot=True)+note('All four markets combined. Higher counts can reflect higher call volume.')))))
        geo_choices.append(('PSAP areas',psap_panel33(d,'ca')))
        geo_choices.append(('Leg patterns',box('Initial leg by place and day',panels('legdetail',[(title,tbl(['Group','Eligible','SR','RNA / SR','Answered / SR'],data0)) for title,data0 in d['groups'].items()])+note('Top six by SR count. State and day use initial attempts. County comes only from a unique local destination lookup.'))))
    if d['mode']=='snapshot':
        geo_choices.append(('Other markets',grid(box('Separate county estimates',tbl(['Reported county','SR calls'],[['San Diego','1,674'],['Los Angeles','1,428'],['Solano','1,032'],['Santa Clara','302']])+note('Earlier broad-call analysis inferred the county from the PSAP ID. Validate with the destination reference before relying on these county labels.')),
             box('Why the local denominator matters',lead('Sacramento was near its traffic share in the earlier screen, while the four markets shown here were above theirs.')+note('A small number of cases spread across a very large traffic base can produce a much lower rate. Use setup geography to discuss origin and a PSAP reference to discuss destination.')))))
    msg=f"The four selected markets account for {pc(counts,m['repeat'],1)} of mapped cases on {pc(total,m['traffic'],1)} of mapped traffic." if m['traffic'] and m['repeat'] else 'No market-level case rate is available for this extract. Check MARKET and site_reference.csv.'
    return slide33(d,'geography',2,'Origin geography','Where did repeat RNA concentrate?',msg,panels('geo',geo_choices),
         ['Lift is a ratio of shares. A market can have many cases because it has a great deal of traffic. Here the comparison uses all eligible named VoLTE attempts with a recorded market.',
          'California is the initial setup geography. The market dots are regional labels. Agency polygons, if available, describe recorded destinations. They do not locate individual callers.'])

def cases33(d):
    ex=d['extra'];rows0=ex['bursts'];ps=d['psaps'];sd=d['markets']['SAN DIEGO'];om=d['sd_without']
    def delta(q):
        return 100*(q['later_y']/q['later_n']-q['early_y']/q['early_n']) if q['later_n'] and q['early_n'] else None
    g,h=delta(sd),delta(om)
    desc='Compare the same two site–PSAP pairs across both periods. The exclusion is a sensitivity check.'
    if g is not None and h is not None:
        desc=f'The change was {g:+.3f} percentage points with all traffic and {h:+.3f} points after exclusion.'
        if g>0 and 0<=h<=g:desc+=f' That removes {1-h/g:.0%} of the increase.'
    def srline(label,q):return [label,frac33(q['early_y'],q['early_n'],3),frac33(q['later_y'],q['later_n'],3)]
    r=d['sites']['14027']
    site=grid(box('Three 15-minute windows',tbl(['Date · UTC','PSAP','USID','Site share','Cells'],[[x['stamp'][5:],x['psap'],x['site'],f"{x['at_site']}/{x['mapped']}" if x['mapped'] else '—',str(x['cells'])] for x in rows0])+
        note('Site share is the number of SR RNA calls with any retry from that site divided by all such calls with known sites at that PSAP. Cells count distinct setup cells at the site.')+
        details('Agency names and comparison traffic',tbl(['PSAP / agency','Site share on other dates'],[[x['psap']+' '+agency33(d,x['psap']),frac33(x['usual'],x['support'])] for x in rows0])+note('Other dates use all named traffic at the same PSAP, UTC hour and study period.'))),
        box('San Diego with and without two pairs',tbl(['Case rate','Early','Later'],[srline('All sites',sd),srline('Excluding pairs',om)])+lead(desc)+
         note('Excluded in both periods, USID 14027 to 60730023 and 60730003. Rates use all eligible VoLTE traffic. This is a different denominator from the burst table.')))
    site+=call('Investigation',f"USID 14027 recorded {num(r['repeat'])} repeat cases across {num(r['devices'])} devices over {num(r['days'])} {'day' if r['days']==1 else 'days'}. Compare incident demand, serving cells and queue occupancy at both destinations.")
    if ex.get('cross_site'):
        site+=details('Dec 17 · site 14027 and two recorded destinations',
            tbl(['UTC start','Devices','SR RNA + retry','RNA again','To 60730023','To 60730003'],ex['cross_site'])+
            note('USID 14027 only, by 15-minute window. A device can recur in more than one window. Other destinations in this burst had different leading sites in V32.'))
    a=ps['60730006'];p=d['persistent_without']
    persist=grid(box('Repeat RNA across destinations',
       tbl(['PSAP','Cases / traffic','Days'],[[i+' '+agency33(d,i),frac33(ps[i]['repeat'],ps[i]['traffic']),num(ps[i]['days'])] for i in ['60730006','60730023','60730005','60730003','60950014']])+note('Days count UTC dates with at least one repeat RNA case.')),
       box('Does one origin explain 60730006?',
         lead(f"{frac33(a['repeat'],a['traffic'])} calls met the repeat RNA definition across {num(a['devices'])} affected devices. Removing sites 13962 and 136869 leaves {frac33(p['repeat'],p['traffic'])}.")+
         tbl(['Origin','Cases / traffic','Days'],[[name,frac33(z['repeat'],z['traffic']),z['days']] for name,z in [('USID 13962',d['pairs']['13962|60730006']),('USID 136869',d['pairs']['136869|60730006']),('Cell 310410080728584',d['cell_psaps']['310410080728584|60730006'])]])+
         note('Site and cell rows may overlap. Verify queueing and handoff on multiple dates.')))
    bay=[]
    for market in ['SF NORTH','SF SOUTH']:
        v=d['market_psaps'][market+'|60950014'];z=d['markets'][market]
        bay.append([market,frac33(v['repeat'],v['traffic']),frac33(z['repeat']-v['repeat'],z['traffic']-v['traffic'])])
    persist+=details('Compare two markets at 60950014',tbl(['Market','PSAP 60950014','Rest of market'],bay))
    old=ex['ordinary_hour'];tl=ex['timeline']
    if tl:
        window=[x for x in tl if 30<=x['minute']<45]
        st={k:sum(x[k] for x in window) for k in ('sr','total','sr_retries','sr_repeat','mgcf')}
        chart=lines33([f"00:{t['minute']:02d}" for t in tl],[('Initial SR',[z['sr'] for z in tl]),('Initial PR',[z['pr'] for z in tl]),('SR RNA with retry',[z['sr_retries'] for z in tl])],interval=(6,8))
        timeline=box('Dec 17 · initial attempts per five minutes',chart+note('The amber interval marks 00:30–00:44 UTC. SR RNA with retry is a subset of initial SR.')) if sum(x['total'] for x in tl) else box('Dec 17 · 00:00–00:59 UTC',note('No named attempts in this selection. Check date and PSAP coverage.'))
    else:
        st=dict(sr=77,total=99,sr_retries=54,sr_repeat=45,mgcf=93)
        timeline=box('Initial SR share at four San Diego PSAPs',
              bar('Dec 17 · 00:30 UTC',77,99,C33[1])+bar('Other dates · same hour',3,362)+
              note('The four PSAPs are 60730003, 60730005, 60730006 and 60730023. Compare this 15-minute window with the same hour on other dates using shares.'))
    sim=grid(timeline,box('What happened within the quarter?',
        tbl(['Initial attempts','Count / base'],[['SR / named calls',frac33(st['sr'],st['total'])],['MGCF / named calls',frac33(st['mgcf'],st['total'])],['SR RNA with retry / named',frac33(st['sr_retries'],st['total'])],['RNA again / SR retries',frac33(st['sr_repeat'],st['sr_retries'])],['SR on other dates',frac33(old['sr'],old['total'])]])+note('Other dates use the same four destinations and UTC hour in the same period.')))
    sim+=call('Check with operations','Compare the four destinations from 00:00 to 01:00 UTC with trunk occupancy, busy counts and incident records. Distinguish a local demand surge from a wider change in SR handling.')
    window=grid(box('Known leg sequences in selected windows',tbl(['UTC start','SR → SR · RNA again','SR → PR · answered'],d['windows'])+note('These columns measure different outcomes. The six selected windows require three or more RNA retries at each of two or more PSAPs. Other or missing next legs are omitted.')),
             box('How to interpret a burst',lead('A site can dominate one destination for a few minutes while contributing very little over the whole study.')+note('These selected windows span all services. The first named observation per device, PSAP and quarter counts once. A device may appear in another group. Never add these rows to the VoLTE case counts.')))
    return slide33(d,'cases',3,'Field cases','Short bursts and recurring destinations',
       'A burst can point to a common event near one site. A pattern across many sites and dates calls for a different test.',
       panels('case',[('Site bursts',site),('Dec 17 timeline' if tl else 'Dec 17 window',sim),('Persistent PSAPs',persist),('Retry sequences',window)]),
       ['Separate the high-volume quarter from the longer-running issue. At 60730023, check 14027 across its cells. The V32 scan found 34 simultaneous windows spanning 38 PSAPs, with 387 cases across services. At 60730006, ask whether different sites share a downstream path on ordinary days.',
        'The earlier broad-call analysis cited 267 SR calls in one quarter. The 99 observations use four PSAPs, the first named call per device and quarter, and all services. These figures are not interchangeable.',
        'The agency names come from a lookup. Only destination records can confirm that an individual call arrived.'])

def positioning33(d):
    m=d['mme'];bas,inc,follow=[m['total'][k] for k in ('baseline','incident','follow')]
    ov=d['overlap'];cell=d['cell']
    p2rows=[]
    for p in [*FOCUS,'total']:
        x=m[p]['baseline'];y=m[p]['incident']
        p2rows.append([p if p!='total' else 'Both',pc(x['zero'],x['n']),pc(y['zero'],y['n']),frac33(y['c3002'],y['known'],3)])
    p2table=tbl(['Pool','Prior P2=0','Dec 15–18','First 3002 · incident'],p2rows)
    if d['mme_daily']:
        daily=box('Missing P2 by UTC day',times33(d,'p2')+note('Amber shading marks Dec 15–18. Days with no observations are gaps.'))
        first=box('First 3002 per known first result',times33(d,'code')+note('Only complete-code days appear in the original V32 plot.' if d['mode']=='snapshot' else 'Uses known first results on each date. Coverage can change across periods.'))
    elif d['mode']=='live':
        daily=box('Missing P2 by UTC day',note('No eligible calls in the two focus pools. Verify the selected dates and positioning flags.'))
        first=box('First 3002 per known first result',note('No covered first-result series for these pools.'))
    else:
        daily=box('Missing P2 by pool and period',''.join(bar(pool+' · '+phase,rec['zero'],rec['n'],C33[j],2,.012) for j,pool in enumerate(FOCUS) for phase,rec in [('Prior',m[pool]['baseline']),('Incident',m[pool]['incident'])])+note('Shared 0–1.2% scale. This snapshot contains period totals.'))
        first=box('First 3002 per known first result',''.join(bar(pool+' · '+phase,rec['c3002'],rec['known'],C33[j],3,.005) for j,pool in enumerate(FOCUS) for phase,rec in [('Prior',m[pool]['baseline']),('Incident',m[pool]['incident'])])+note('The common scale runs from 0 to 0.5% of known first results.'))
    summary=box('North Central focus pools',p2table+note(f"Across both pools, missing P2 rose from {frac33(bas['zero'],bas['n'])} to {frac33(inc['zero'],inc['n'])} during the original investigation." if d['mode']=='snapshot' else f"Missing P2 was {frac33(bas['zero'],bas['n'])} in the prior period and {frac33(inc['zero'],inc['n'])} during the incident.")+
              note(f"Follow-up, Dec 19–20 · {frac33(follow['zero'],follow['n'])} P2 zeros and {num(follow['c3002'])} first 3002 results. The follow-up spans a weekend."))
    pop='Unique GMLC calls over 30 s with LSR = 1 and known P2_LOCATE. Prior dates are Tuesdays–Fridays, Nov 11–Dec 13.'
    trend=grid(daily,summary)+call('Cohort',pop)
    status=grid(first,box('How much overlap with repeated RNA?',
        lead(f"{frac33(ov['first3002'],ov['known'])} repeat RNA cases with known initial positioning results had first code 3002.")+
        note(f"{num(d['overall']['repeat']-ov['known'])} lacked the first result. Among {num(ov['inc_retries'])} retries after SR RNA during the incident, {num(ov['inc_focus'])} started in the focus pools and {num(ov['inc_pool_unknown'])} lacked a pool.")+
        note('The overlap check uses the initial call before imposing the positioning duration filter.')))
    status+=call('Timing check',f"{frac33(inc['band'],inc['timed'])} timed first 3002 results fell between 35.0 and 35.3 seconds. Compare their Origin-Host values and configured timers.")
    info=d['extra']['timing'];a=info['3002'];b=info['2001']
    def seconds(v):return f'{v:.2f} s' if v is not None else '—'
    if 'bins' in a:
        chart=lines33(d['extra']['bin_labels'],[(code,[x*100/z['timed'] if z['timed'] else None for x in z['bins']]) for code,z in info.items()],True,barplot=True)
        timingbox=box('Share of timed responses by delay in seconds',chart+note('Each code uses its own timed denominator. The 35–35.3 second bin includes both endpoints.'))
    else:
        timingbox=box('Median first response delay',lines33(['First 2001','First 3002'],[('Seconds',[b['median'],a['median']])],barplot=True)+note('The 3002 median comes from the timing review. The 2001 comparison comes from the supplemental analysis. Confirm equivalent samples in the local run.'))
    timing=grid(timingbox,box('Does the delay fit a common timer?',
        tbl(['First code','Median','95th percentile','35.0–35.3 s'],[[code,seconds(z.get('median')),seconds(z.get('p95')),frac33(z.get('band'),z.get('timed'))] for code,z in info.items()])+
        lead('A narrow band of delays warrants a timer review. The interval alone cannot identify the network element responsible.')+
        note('Compare the first positioning response and send timestamps. Check peer logs, relay changes and the source of each returned code.')))
    if inc['c3002']:
        timing+=call('Location result',f"{num(inc['c3002']-inc['z3002'])} of {num(inc['c3002'])} calls with first code 3002 still had P2_LOCATE = 1. Trace any later positioning requests separately.")
    pr=[]
    for i,z in d['mme_psaps'].items():
        a1=z['baseline'];b1=z['incident'];pr.append([i,pc(a1['zero'],a1['n']),frac33(b1['zero'],b1['n']),frac33(b1['c3002'],b1['known'])])
    diff=inc['zero']-bas['zero']*inc['n']/bas['n'] if inc['n'] and bas['n'] else None
    excess=[]
    if diff is not None:
        for k,title in [('z3002','3002'),('z4225','4225'),('remaining','Other / absent')]:
            def yy(v):return v[k] if k in v else v['zero']-v['z3002']-v['z4225']
            e=yy(bas)*inc['n']/bas['n'];excess.append([title,num(yy(inc)),f'{e:.1f}',f'{yy(inc)-e:+.1f}'])
    bycode=grid(box('Two destinations selected in V32',tbl(['PSAP','Prior zero','Incident zero','First 3002'],pr)+
        note('180970008 is in the M-NC-E comparison. 390350010 is in M-NC-N. Each first-code rate uses known first results. A destination ID alone does not establish receipt.')+
        details('Earlier node and market findings',note('In V32, three selected nodes serving 180970008 had 19/387 zeros versus 20/1,365 elsewhere at that PSAP. Among those 19, 16 had 4225 and three had 3002. The Indianapolis market rose from 95/21,600 zeros (0.44%) to 69/4,556 (1.51%). Chicago recorded 124/12,950 (0.96%), similar to the pool rate.'))),
        box('Which first codes accompanied excess zeros?',tbl(['Code','Zeros','Expected','Excess'],excess)+
        note('Expected counts scale prior zeros by eligible call volume. This comparison describes the change without assigning cause.')))
    if diff is not None:bycode+=call('Volume adjustment',f"{diff:+.1f} P2_LOCATE zeros relative to the prior rate. Check 3002 timing and 4225 concentration separately.")
    followcell=grid(box('When P2_SUCCESS started at zero',
        bar('Same setup cell',cell['same_zero'],cell['same_n'],C33[1])+bar('Changed cell',cell['changed_zero'],cell['changed_n'])+
        note(f"{num(cell['unreadable'])} of {num(cell['total'])} retries had unreadable or unresolved P2 outcomes and are outside the two rates.")),
        box('What this comparison can establish',lead('This comparison uses selected retries after an answered call. A device can move for reasons that also affect positioning.')+
            note('The first eligible answered call per device and period must have a comparison at the same PSAP, date, duration band and six-hour block. Check cell configuration across independent devices before concluding there is a fault.')))
    followcell+=call('Separate measurements','P2_SUCCESS is the answered-call comparison shown here. P2_LOCATE is the GMLC flag in the pool charts.')
    ref=psap_panel33(d,'nc')
    if not ref and d['nc_states'] and any(t[1] in ('MI','IL','IN','MO','TN','OH','IA','MN','WI','MICHIGAN','ILLINOIS','INDIANA','MISSOURI','TENNESSEE','OHIO','IOWA','MINNESOTA','WISCONSIN') for t in d['nc_states']):
        ref=grid(box('Selected origin states · Dec 15–18',region33(d,'nc')),
              box('First 3002 per known first result',tbl(['Pool','State','First 3002 / known'],[
                 [p,st,frac33(y,n,3)] for p,st,y,n in d['nc_states']])+
                 note('Each pool contributes up to three setup states by first 3002 count. The rows show selected states and exclude records with unknown state.')))
    if d['mme_daily']:
        raw=[(x['pool'],date.fromisoformat(x['date']),x['n'],x['c3002'],x['known']) for x in d['mme_daily']]
        chart=mme_chart(raw)
        if chart:
            status+=details('V32 daily plot · complete first-code coverage only',chart+note('The original plot includes a pool-day only if every eligible call has a known first result. Gaps are intentional.'))
        orig=mme_chart([(x['pool'],date.fromisoformat(x['date']),x['n'],x['zero'],x['n']) for x in d['mme_daily']],True)
        trend+=details('V32 daily plot · P2_LOCATE = 0',orig)
    choices=[('Missing P2',trend),('First 3002',status),('Response timing',timing),('Destinations & excess',bycode),('Same cell',followcell),('PSAP map' if d['maps'].get('nc') else 'State map',ref)]
    msg=f"Both focus pools combined · {num(bas['c3002'])} first 3002 results over {num(bas['days'])} prior days and {num(inc['c3002'])} over {num(inc['days'])} incident days. Compare the rates below."
    return slide33(d,'positioning',4,'MME positioning','What changed during December 15–18?',msg,panels('mme',choices),
        ['This analysis is independent of the original IMS join. Separate missing P2 from a particular first result. They can overlap, and a later attempt can recover location.',
         'Show the first 3002 and response timing charts. Ask which component generated the answer, whether a 35-second timer is configured, and whether follow-up returned to baseline. Do not assign the fault to a particular MME on volume alone.'])


def stress33(d):
    v=d['legs']['all']
    residual=d['overall']['retries']-v['ss']-v['sp']
    upper=ratio(v['ss_answer']+residual,v['ss']+residual)
    lower=ratio(v['sp_answer'],v['sp']+residual)
    if not min(v['ss'],v['sp']):
        return box('Sensitivity to other leg labels',note('Both SR and PR retries are required to compute the bounds.'))
    explanation=('The two bounds remain separated.' if lower>upper else 'These conservative bounds overlap.')
    a=box('Could the remaining retry labels close the gap?',
       lead(f"{num(residual)} retries fell outside SR → SR and SR → PR. {explanation}")+
       bar('Upper bound · SR',v['ss_answer']+residual,v['ss']+residual,C33[1])+
       bar('Lower bound · PR',v['sp_answer'],v['sp']+residual)+
       note('In one scenario, assign every remaining retry to SR and count all as answered. In the other, assign all to PR and count none as answered. These extremes test missing and other labels. They assume the two observed groups were classified correctly.'))
    rows=[]
    for name,key in [('Prior','baseline'),('Dec 15–18','incident')]:
        m=d['mme']['total'][key]
        rows.append([name,frac33(m['zero'],m['n']),frac33(m['zero']-m['z3002'],m['n']-m['c3002'])])
    b=box('How much of the P2 change remains?',
        tbl(['Period','All eligible','Excluding first 3002'],rows)+
        note('Remove first 3002 calls from both the P2 zero count and the eligible call count. Missing first results remain in the comparison.')+
        note('A remaining difference warrants a separate look at 4225, call mix and result coverage. This exclusion cannot establish cause.'))
    return grid(a,b)
def actions33(d):
    """Conclude with three findings from this run and a specific trace request for each."""
    fixed=d['legs']['same'];loc=d['mme']['total'];inc=loc['incident'];prev=loc['baseline']
    ps=d['psaps']['60730006'];site=d['sites']['14027'];cov=d['coverage']['esroute']
    ov=d['overlap'];allcalls=d['overall'];west=d['pools']['M-SW-E']
    if fixed['ss'] and fixed['sp']:
        answer=f"With PSAP, cell and site fixed, IMS marked {pc(fixed['ss_answer'],fixed['ss'])} of SR retries and {pc(fixed['sp_answer'],fixed['sp'])} of PR retries answered."
    else:
        answer='Comparable SR and PR retries with unchanged PSAP, cell and site were unavailable.'
    if site['repeat'] or ps['repeat']:
        field=(f"Site 14027 had {num(site['repeat'])} cases on {num(site['days'])} date" +
               ('' if site['days']==1 else 's') + f". PSAP 60730006 had {num(ps['repeat'])} cases on {num(ps['days'])} date" + ('.' if ps['days']==1 else 's.'))
    else:
        field='The two selected historical examples had no repeat cases in this extract. Verify dates and mapping coverage.'
    if prev['n'] and inc['n']:
        location=f"P2_LOCATE was zero on {pc(prev['zero'],prev['n'])} of prior calls and {pc(inc['zero'],inc['n'])} during Dec 15–18."
        if inc['timed']:location+=f" {num(inc['band'])}/{num(inc['timed'])} timed 3002 results fell at 35.0–35.3 s."
    else:
        location='One or both comparison periods lack eligible positioning calls. Check date coverage and LSR flags.'
    overview=tbl(['Priority','Observed evidence','What to verify'],[
        ['IMS routing',answer,'Check when TERM_LEG is assigned. Compare handoff, alerting and answer times on each attempt.'],
        ['Site and PSAP',field,'Compare site demand and alarms with destination queue activity on burst and ordinary dates.'],
        ['Positioning',location,'Identify the source of 3002 and inspect timers. Review 4225 at 180970008 separately.']])
    if ov['known']:
        link=f"First code 3002 appeared on {num(ov['first3002'])}/{num(ov['known'])} repeat RNA cases with a known initial result. {num(allcalls['repeat']-ov['known'])} lacked a result."
    else:
        link='No known first result was available in the repeat RNA group.'
    summary='<div class="readable">'+box('Three questions for engineering',overview)+'</div>'+call('Same-call check',link)
    plan=tbl(['Owner','Trace sample','Evidence to compare'],[
        ['IMS and routing','Typical pairs, answered SR exceptions and PR retries marked RNA again.','Compare the routing decision with label assignment, release and classification.'],
        ['MGCF and PSAP','Calls to 60730006 and 60950014 on several dates.','Reconcile outbound trunk, destination arrival and answer supervision with the IMS outcome.'],
        ['Access and capacity','Dec 17, 00:00–01:00 UTC. Compare site 14027 with nearby sites.','Align per-cell load, demand, alarms, busy counts and queues for the same destinations.'],
        ['Positioning','First codes 3002 and 4225 in the two focus pools.','Compare responding host, timer settings, Dec 14–15 changes and subsequent recovery.']])
    checklist='<div class="readable">'+box('Trace requests',plan+note('Keep route details, site identifiers and trace records inside the authorized environment.'))+'</div>'
    route=tbl(['What was recorded?','Study group','Comparison'],[
        ['ESInet route available',frac33(cov['repeat'],allcalls['repeat'])+' in repeat RNA cases',frac33(cov['traffic'],allcalls['traffic'])+' in eligible VoLTE traffic'],
        ['RNA again after SR RNA',frac33(west['repeat'],west['retries'])+' in M-SW-E',frac33(allcalls['repeat']-west['repeat'],allcalls['retries']-west['retries'])+' elsewhere'],
        ['First code 4225',frac33(ov['first4225'],ov['known'])+' before repeat RNA',frac33(ov['ans4225'],ov['ans_known'])+' before an answered retry']])
    limits='<div class="readable">'+box('Limits of the available records',route+note('The 4225 comparison uses known initial codes before the positioning duration filter. Check duration and call mix before attributing a difference to positioning.'))+'</div>'
    limits+=call('Trace evidence','The recorded leg cannot establish the physical route. Confirm the handoff and downstream receipt independently.')
    return slide33(d,'actions',5,'Engineering review','Which calls should we trace first?',
        'Review the voice and positioning evidence separately. Use the same call identifiers and timestamps to test any proposed connection.',
        panels('action',[('Findings',summary),('Trace requests',checklist),('Coverage and limits',limits)]),
        ['First, confirm the event order for the SR and PR labels. Include unusual outcomes in both groups so the review can detect classification differences.',
         'Next, compare the short burst at site 14027 with the recurring destination pattern at 60730006. Different sites may share a downstream handoff.',
         'Finally, identify the host returning the positioning result and compare the measured response delay with configured timers. Agree who will collect each trace and when the team will review it.'])

def methods33(d):
    s=lead('Use ← and → to move between sections, Home to restart, End for the trace plan and N for speaker notes. Present starts at the voice comparison. Press Esc to close a dialog or exit full screen.')
    if d['mode']=='snapshot':
        if d['mme_daily']:s+=note('Daily positioning points came from the local V32 HTML. Baseline and incident P2 totals reconciled against both historical pool summaries.')
        s+=note('Historical briefing based on the supplied V32 evidence, V31 timing summary and supplementary review. Figures were transcribed or calculated from their aggregates. The MGCF population, county estimates and 2001 timing came from the separate review. The local masters supply the daily plots, hourly comparisons and additional geographic detail. A matching V32 HTML can also supply the daily MME chart.')
    else:
        s+=note(('Saved calculation from ' if d.get('cached') else 'Local calculation from ')+d['created']+
                f". IMS clock · {d['clock'] or 'missing'}, adjustment {d['shift']} s. {num(d['gaps'])} UTC hours had no in-scope records.")
        s+=details('Local source status',tbl(['Source','Mode','Details'],d['sources']))
    s+=tbl(['Data check','Covered / eligible'],[
        ['Linked records in scope',frac33(d['linked'],d['scope'])],
        *[[n,frac33(d['coverage'][k]['traffic'],d['overall']['traffic'])] for n,k in [('Setup state','state'),('Market','market'),('Site','site'),('Recorded destination','psap'),('ESInet route','esroute')]]])
    s+=details('Populations and definitions',note('PSAP means public safety answering point. USID identifies a site. IMS supplies the recorded voice outcome and SR or PR leg label. The GMLC export supplies call timing and positioning results. MME rows group positioning traffic by the mobility management entity. MGCF is the media gateway control function.')+
        note('V32 uses a unique call ID, IMS and GMLC times within five minutes and a named initial VoLTE outcome. Follow the GMLC device key across calls. Require ten minutes of prior quiet and observation coverage, exclude overlapping and ambiguous attempts and inspect the next start within 120 seconds after the estimated end. Drop tests, simulations and Wi-Fi from this voice cohort. A retry can use another service. The burst study selects one named initial attempt per device, PSAP and quarter across services.')+
        note('An IMS answer label cannot establish two-way audio. A recorded destination cannot prove PSAP receipt. A dash denotes unavailable data or a missing denominator. First-code rates use known codes. P2_LOCATE zeros use the full eligible positioning sample and can overlap with a 3002 or 4225. P2_SUCCESS is a different field on a selected set of answered calls.'))
    s+=details('Maps and agency names',note(d['maps']['note'])+note('State outlines use U.S. Census Bureau data via us-atlas 3.0.1. Regional markers represent approximate market centers. Local maps use the supplied PSAP geometry when available. Names missing from the local lookup fall back to the five agency matches reported in the additional review. Verify coverage and effective dates before relying on them.'))
    s+=details('Other leads from the separate review',note('The earlier analysis reported about 22 more RNA and 20 more repeat attempts per 1,000 calls with WDLS 44/50 fallback after balancing. It also flagged cells without IMS linkage, repeat dialing, the ATEGA route and different NOESCF and ECRC patterns. These secondary observations need their own coverage and cohort checks.'))
    return dialog33('methods','Methods & coverage',s)

def doc33(d):
    live=d['mode']=='live'
    name='Saved run' if d.get('cached') else ('Local run' if live else 'Historical briefing')
    links=[('retries','Retry outcomes'),('geography','Geography'),('cases','Field cases'),('positioning','MME positioning'),('actions','Trace plan')]
    nav=''.join(f'<a href="#{key}"><span>0{index}</span>{esc(title)}</a>' for index,(key,title) in enumerate(links,1))
    start='retries'
    content=first33(d)+geography33(d)+cases33(d)+positioning33(d)+actions33(d)
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>E911 findings · {name}</title>{STYLE33}</head>
<body data-open="{start}">
<header><div class="wrap top">
<div class="mark"><svg viewBox="0 0 40 30" aria-hidden="true"><path d="M1,16H9L14,4L21,26L27,11L31,16H39" fill="none" stroke="#7ce3d1" stroke-width="3" stroke-linejoin="round"/></svg>E911 findings<span>{name}</span></div>
<div class="tools"><button data-dialog="methods">Methods</button><button data-dialog="notes">Notes</button><button class="primary" id="present">Present</button></div></div></header>
<div class="navbar"><nav class="wrap" aria-label="Report sections">{nav}</nav></div>
<main class="wrap">{content}
<footer class="foot"><div>Restricted · Network engineering &nbsp; / &nbsp; {name} &nbsp; · &nbsp; UTC unless indicated</div>
<div class="navar"><a href="#actions" id="back">← Back</a><span id="count"></span><a href="#geography" id="next">Next →</a></div></footer></main>
{methods33(d)}
<noscript>Enable JavaScript to use the offline navigation and charts.</noscript>
{SCRIPT33}
<!-- State outlines / us-atlas 3.0.1
{ATLAS_LICENSE} -->
</body></html>"""




# -------- main --------
def additional33(db, d):
    """Keep the same denominators when exploring initial leg labels."""
    q=db.execute
    groups={}
    for name,col in (('State','state'),('PSAP','ps'),('UTC day','dy')):
        values=q(f"""SELECT {col},count(*),countif(sr),countif(sr AND flow='RNA'),
                     countif(sr AND flow='Answered') FROM v32_v WHERE {col} IS NOT NULL
                     GROUP BY 1 ORDER BY 3 DESC,1""").fetchall()
        if name=='PSAP':
            d['destination_counts']={ps:[n,s,y,a] for ps,n,s,y,a in values}
        groups[name]=[[str(k),num(n),num(s),pc(y,s),pc(a,s)] for k,n,s,y,a in values[:6]]
    d['groups']=groups
    d['mgcf']=[[label,num(n),pc(y,n),pc(a,n)] for label,n,y,a in q("""
           SELECT term,count(*),countif(flow='RNA'),countif(flow='Answered')
           FROM v32_v WHERE state IN ('CA','CALIFORNIA') AND provider='MGCF'
           AND term IN ('E911_PR','E911_SR') GROUP BY term ORDER BY term""").fetchall()]
    # Recalculate selected simultaneous burst windows across all recorded services.
    raw=q("""WITH ranked AS (
        SELECT gid,ps,time_bucket(INTERVAL '15 minutes',t0) AS qtr,term,flow,rpt120,after_flow
        FROM episodes WHERE dev IS NOT NULL AND ps IS NOT NULL AND
          flow IN ('Answered','RNA','Blocked','Dropped','Redirect') AND
          time_bucket(INTERVAL '15 minutes',t0) IN (timestamp '2026-12-17 00:30',timestamp '2026-12-13 18:45',
          timestamp '2026-12-09 20:00',timestamp '2026-12-17 00:15',timestamp '2026-11-21 22:00',
          timestamp '2026-11-27 21:30')
        QUALIFY row_number() OVER (PARTITION BY period,dev,ps,time_bucket(INTERVAL '15 minutes',t0)
            ORDER BY t0,gid)=1),
        qualifies AS (SELECT qtr,ps FROM ranked WHERE flow='RNA' AND rpt120 GROUP BY 1,2
          HAVING count(*)>=3 QUALIFY count(*) OVER (PARTITION BY qtr)>=2)
        SELECT a.qtr,countif(r.next_term='E911_SR' AND a.after_flow='RNA'),
          countif(r.next_term='E911_SR'),countif(r.next_term='E911_PR' AND a.after_flow='Answered'),
          countif(r.next_term='E911_PR') FROM ranked a SEMI JOIN qualifies USING(qtr,ps)
          JOIN returns r ON a.gid=r.gid WHERE a.term='E911_SR' AND a.flow='RNA' AND a.rpt120
          GROUP BY a.qtr ORDER BY a.qtr DESC""").fetchall()
    d['windows']=[[t.strftime('%b %d · %H:%M'),f'{y}/{n}' if n else '—',f'{a}/{s}' if s else '—'] for t,y,n,a,s in raw]
    d['nc_states']=[list(x) for x in q("""SELECT pool,state,countif(rc=3002),count(rc) FROM mm_all
            JOIN geo32 USING(gid) WHERE phase='Incident' AND lsr=1 AND loc IN (0,1)
            AND secs>30 AND isfinite(secs) AND pool IN (?,?) AND state IS NOT NULL
            GROUP BY 1,2 QUALIFY row_number() OVER (PARTITION BY pool ORDER BY countif(rc=3002) DESC,state)<=3
            ORDER BY 1,3 DESC,2""",list(FOCUS)).fetchall()]

def maps33(d,folder,args):
    metrics=dict(d['extra']['mapmetrics'],lookup=d['destination_counts'])
    # Allow a county/name lookup for any PSAP in the VoLTE population.
    d['maps']=psapmaps33(folder,metrics,args.psap_file,args.psap_id_field,args.psap_name_field)
    county={}
    for ps,values in d['destination_counts'].items():
        label=d['maps']['counties'].get(ps)
        if label:
            county[label]=[a+b for a,b in zip(county.get(label,(0,0,0,0)),values)]
    if county:
        d['groups']['County']=[[k,num(n),num(s),pc(y,s),pc(a,s)]
            for k,(n,s,y,a) in sorted(county.items(),key=lambda item:(-item[1][1],item[0]))[:6]]
    print(d['maps']['note'])

def compute33(db,folder,args,work):
    print('1/4  Linking the two master exports and checking timelines ...',flush=True)
    clock=stage(db,folder,args.start,args.split,args.stop,args.ims_time,args.ims_shift,(args,work))
    build_episodes(db)
    print('2/4  Resolving geography, first positioning results and leg codes ...',flush=True)
    geo32(db,folder,args)
    voice_data32(db)
    mme_table(db,args)
    prepare_causes31(db)
    print('3/4  Computing voice, burst and positioning comparisons ...',flush=True)
    d=storydata33(db,args)
    d.update(mode='live',start=args.start,split=args.split,stop=args.stop,clock=clock,shift=args.ims_shift,
             extra=timeplots33(db,args),cell=samecell33(db,args),created=datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC'))
    d['linked'],d['scope']=db.execute("SELECT count(*) FILTER(WHERE link='Linked'),count(*) FROM events").fetchone()
    d['gaps']=db.execute('SELECT count(*) FROM availability WHERE n=0').fetchone()[0]
    d['sources']=db.execute("SELECT feed,source_kind,info FROM source_log31 ORDER BY 1,2").fetchall()
    additional33(db,d)
    print('4/4  Preparing maps and presentation tables ...',flush=True)
    return d

def selftest33():
    from html.parser import HTMLParser
    class Check(HTMLParser):
        def __init__(self):
            super().__init__()
            self.ids=set()
            self.links=set()
        def handle_starttag(self,tag,attrs):
            a=dict(attrs)
            if 'id' in a:
                if a['id'] in self.ids:raise ValueError('Duplicate element '+a['id'])
                self.ids.add(a['id'])
            if 'aria-controls' in a:self.links.add(a['aria-controls'])
    d=history33()
    checker=Check()
    checker.feed(doc33(d))
    if checker.links-checker.ids or len(checker.links)<15:raise ValueError('Panel references failed')
    if d['mme']['total']['incident']['zero']!=sum(d['mme'][k]['incident']['zero'] for k in FOCUS):
        raise ValueError('Pool counts disagree.')
    if sum(d['markets'][k]['repeat'] for k in MARKETS33)!=1202:raise ValueError('Market counts disagree.')
    print('Historical totals, offline HTML and panel references passed.')
    if not duckdb:
        print('Install duckdb to run the synthetic end-to-end test.')
        return
    with tempfile.TemporaryDirectory() as temp:
        folder=Path(temp)
        config=argparse.Namespace(start=START,split=SPLIT,stop=STOP,ims_time='auto',ims_shift=0,oracle='off',
            fill_blanks=False,market_column='MARKET',state_column='STATE',env_file=None)
        with (folder/GMLC).open('w',newline='') as fg,(folder/IMS).open('w',newline='') as fi:
            g=csv.DictWriter(fg,list(G_COLUMNS.values())+list(G_EXTRA.values()))
            i=csv.DictWriter(fi,list(I_COLUMNS.values())+list(I_EXTRA.values())+['STARTTIMEHUMAN'])
            g.writeheader()
            i.writeheader()
            for j,(hour,leg,outcome) in enumerate([('12:20:00','SR','RNA'),('12:21:00','PR','ANSWERED'),
                    ('12:12:00','SR','RNA'),('12:13:00','SR','RNA')]):
                t='2026-12-17 '+hour
                dev=str(310000000000001+j//2)
                g.writerow(dict(UNIQ911_CID=str(100+j),CALL_BEGIN_TIME_UTC=t,CALL_DURATION_SEC=40,
                    P2_SUCCESS=0,SETUP_ECGI_DEC='310410222222222',PSAP_ID='60730006',IMEI=dev,COMPLETE_CALL='Y',
                    EXCEPTION_FLAG=0,TEST_CALL=0,PSAP_SIM_CALL=0,UMTS_PRESENCE=0,MARKET='SAN DIEGO',STATE='CA',
                    USID='14027',MME_POOL_NAME='M-NC-N',PL_RESULT_CODE='3002',P2_LOCATE=0,USED_IN_LSR=1,
                    PSL_FIRST_SENT_TIME=t,PSL_FIRST_RESPONSE_TIME=t[:-2]+'35'))
                i.writerow(dict(UNIQ911_CID=str(100+j),CLASSIFICATION=outcome,MO_IMEI=dev,STARTTIMEHUMAN=t,
                    SERVICE='VOLTE',TERM_LEG='E911_'+leg,ESINET_PROVIDER='MGCF'))
        with duckdb.connect() as db:
            test=compute33(db,folder,config,folder)
        if (test['overall']['repeat'],test['overall']['sp_answer'],test['mme']['total']['incident']['band'])!=(1,1,4):
            raise ValueError('Synthetic stage checks failed. Review eligibility, labels, or time parsing.')
        test['maps']=dict(names={},ca=[],nc=[],note='Self-test')
        checker=Check()
        html=doc33(test)
        checker.feed(html)
        if checker.links-checker.ids or 'actions' not in checker.ids or 'data-open="retries"' not in html or html.count('<article ')!=5:
            raise ValueError('Presentation navigation failed.')
        print('Synthetic SR, PR, repeated RNA, 3002 timing and all five presentation sections passed.')


def main():
    p=argparse.ArgumentParser(description=__doc__,formatter_class=argparse.RawDescriptionHelpFormatter)
    source=p.add_mutually_exclusive_group()
    source.add_argument('--snapshot',action='store_true',help='Render the supplied historical aggregates without the master CSVs.')
    source.add_argument('--from-cache',type=Path,help='Render saved local aggregates without reading the masters.')
    source.add_argument('--self-test',action='store_true',help='Test the briefing and, if DuckDB is installed, a miniature synthetic run.')
    source.add_argument('--oracle-check',action='store_true',help='Check Oracle schemas without retrieving calls.')
    p.add_argument('--data-dir',type=Path,help='Folder containing the two master exports and optional supplements.')
    p.add_argument('--v32-html',type=Path,help='With --snapshot, read matching daily MME chart points from your V32 HTML.')
    p.add_argument('--output-dir',type=Path,default=Path.cwd()/'results')
    p.add_argument('--cache',type=Path,help='Save aggregate results in a new .json file. Do not include subscriber records.')
    p.add_argument('--start',default=START)
    p.add_argument('--split',default=SPLIT)
    p.add_argument('--stop',default=STOP,help='Exclusive UTC end date. Event comparisons stay anchored to December 2026.')
    p.add_argument('--ims-time',default=IMS_TIME_COLUMN)
    p.add_argument('--ims-shift',type=int,default=IMS_SHIFT_SECONDS,help='Verified clock adjustment, seconds.')
    p.add_argument('--market-column',default='MARKET')
    p.add_argument('--state-column',default='STATE')
    p.add_argument('--oracle',choices=('auto','required','off'),default=None,help='Default off. Auto permits configured Oracle supplements.')
    p.add_argument('--env-file',type=Path)
    p.add_argument('--fill-blanks',action='store_true')
    p.add_argument('--psap-file',type=Path,help='Local MapInfo .tab, GeoJSON, CSV or TSV. Default searches for psap/Final_Join.tab.')
    p.add_argument('--psap-id-field')
    p.add_argument('--psap-name-field')
    args=p.parse_args()
    if args.v32_html and not args.snapshot:p.error('Use --v32-html with --snapshot. A local run already computes daily MME rates.')
    if args.self_test:return selftest33()
    if args.snapshot and any(x.split('=')[0] in {'--data-dir','--psap-file','--psap-id-field','--psap-name-field','--start','--split','--stop','--oracle','--env-file','--ims-shift','--ims-time','--state-column','--market-column','--fill-blanks'} for x in sys.argv[1:]):
        p.error('Historical mode uses fixed dates and embedded regional maps. Omit --snapshot to calculate from local exports.')
    for key,col in (('geo_market',args.market_column),('geo_state',args.state_column)):
        col=col.strip().upper()
        if not re.fullmatch(r'[A-Z][A-Z0-9_$#]{0,127}',col) or col in set(G_COLUMNS.values())|{v for k,v in G_EXTRA.items() if k!=key}:
            p.error('Use valid and distinct unmapped state and market column names.')
        G_EXTRA[key]=GMLC31[key]=col
    try:
        if not all(date.fromisoformat(x).isoformat()==x for x in (args.start,args.split,args.stop)) or not args.start<args.split<args.stop:
            raise ValueError()
    except ValueError:p.error('Supply dates as YYYY-MM-DD with start < split < stop.')
    folder=(args.data_dir or DATA_DIR).resolve()
    if args.oracle is None:args.oracle='auto' if args.oracle_check or args.env_file else 'off'
    if args.oracle_check:
        if args.oracle=='off':p.error('Choose --oracle auto or required to check Oracle access.')
        return oracle_check31(args,folder)
    if args.cache:
        if args.snapshot or args.from_cache:p.error('--cache requires a new local calculation.')
        if args.cache.suffix.lower()!='.json' or args.cache.exists():p.error('Choose a new .json cache filename to avoid overwriting existing files.')
    out=args.output_dir.resolve()
    out.mkdir(parents=True,exist_ok=True)
    stamp=datetime.now().strftime('%Y%m%d_%H%M%S_%f')
    if args.snapshot:
        print('Historical presentation from supplied aggregates. No master CSVs were used.')
        d=history33()
        if args.v32_html:
            if not args.v32_html.is_file():p.error('V32 HTML file missing.')
            archived_mme33(args.v32_html,d)
        prefix='E911_Brief_Historical_'
    else:
        prefix='E911_Brief_Local_'
        if args.from_cache:
            if any(x.split('=')[0] in {'--start','--split','--stop','--oracle','--env-file','--ims-shift','--ims-time','--state-column','--market-column','--fill-blanks'} for x in sys.argv[1:]):
                p.error('A saved run retains its input dates and settings. Rerun the masters to change them.')
            record=json.loads(args.from_cache.read_text(encoding='utf-8'))
            if record.get('schema') not in ('e911-brief-1','e911-v33-2') or record.get('data',{}).get('mode')!='live':
                p.error('Expected an aggregate JSON file created by this version.')
            d=record['data']
            d['cached']=True
            print('Using aggregates calculated '+d['created']+'. No new calls read.')
        else:
            for name in (GMLC,IMS):
                if not (folder/name).is_file():p.error('File missing: '+str(folder/name)+'. Use --data-dir or --snapshot.')
            if duckdb is None:p.error('Install DuckDB for local analysis with python -m pip install "duckdb>=1.4.3,<2".')
            with tempfile.TemporaryDirectory(prefix='e911_work_',dir=out) as temp:
                with duckdb.connect(str(Path(temp)/'local.duckdb'),config=dict(threads=THREADS,memory_limit=MEMORY,
                             temp_directory=str(Path(temp)/'spill'),preserve_insertion_order=False)) as db:
                    d=compute33(db,folder,args,Path(temp))
            if args.cache:
                payload=json.dumps(dict(schema='e911-brief-1',data=d),allow_nan=False,ensure_ascii=False)
                args.cache.parent.mkdir(parents=True,exist_ok=True)
                with args.cache.open('x',encoding='utf-8') as fp:fp.write(payload)
                print('Saved aggregates to',args.cache)
        maps33(d,folder,args)
    text=doc33(d)
    path=out/(prefix+stamp+'.html')
    with path.open('x',encoding='ascii',errors='xmlcharrefreplace') as fp:fp.write(text)
    print(path)

if __name__=='__main__':
    try:main()
    except Input31 as exc:raise SystemExit(str(exc)) from None


