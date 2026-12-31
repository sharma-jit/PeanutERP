#!/usr/bin/env python3
"""Groundnut ERP | Python 3.10+ | Run: python peanut_erp.py
Database: PostgreSQL via DATABASE_URL env var, or SQLite (peanut_erp.sqlite3 / DB_PATH).
"""
import sqlite3, os, secrets, hashlib, hmac, getpass, html, csv, io, time, sys, smtplib, re, ssl, queue, gzip
from email.message import EmailMessage
from pathlib import Path
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit, urlencode, unquote
from http import cookies
try: import pg8000.dbapi as pgdb
except ImportError: pgdb=None

DB=Path(os.environ.get('DB_PATH') or Path(__file__).resolve().with_name('peanut_erp.sqlite3'))
DATABASE_URL=os.environ.get('DATABASE_URL','').strip()
PORT=int(os.environ.get('PORT','8000'))
PAGE_SIZE=8
SESSIONS={}
DB_ERRORS=(sqlite3.Error,pgdb.Error) if pgdb else (sqlite3.Error,)
INTEGRITY_ERRORS=(sqlite3.IntegrityError,pgdb.IntegrityError) if pgdb else (sqlite3.IntegrityError,)
PRODUCTS={
    'shingdana':'Shingdana / शिंगदाना',
    'fada':'Fada / फाड़े',
    'kacchi_mungfali':'Small peanuts (Kacchi mungfali) / कच्ची मूंगफली',
}
PROD_COLS=tuple(PRODUCTS.keys())
try: IST=ZoneInfo('Asia/Kolkata')
except ZoneInfoNotFoundError: IST=timezone.utc

def today_date(): return datetime.now(IST).date()
def today_iso(): return today_date().isoformat()
def now_stamp(): return datetime.now(IST).strftime('%Y-%m-%d %H:%M IST')

SCHEMA='''
CREATE TABLE IF NOT EXISTS users(name TEXT PRIMARY KEY, salt TEXT NOT NULL, hash TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN ('admin','staff')));
CREATE TABLE IF NOT EXISTS lots(id INTEGER PRIMARY KEY AUTOINCREMENT);
CREATE TABLE IF NOT EXISTS purchases(id INTEGER PRIMARY KEY AUTOINCREMENT, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, supplier TEXT NOT NULL, material TEXT NOT NULL, dana_pct TEXT NOT NULL DEFAULT '', grams INTEGER NOT NULL CHECK(grams>0), rate INTEGER NOT NULL, unit TEXT NOT NULL, base INTEGER NOT NULL, transport INTEGER NOT NULL, total INTEGER NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS transfers(id INTEGER PRIMARY KEY AUTOINCREMENT, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, grams INTEGER NOT NULL CHECK(grams>0), machine TEXT NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS production(id INTEGER PRIMARY KEY AUTOINCREMENT, transfer INTEGER NOT NULL UNIQUE REFERENCES transfers(id), day TEXT NOT NULL, shingdana INTEGER NOT NULL, fada INTEGER NOT NULL, kacchi_mungfali INTEGER NOT NULL DEFAULT 0, shells INTEGER NOT NULL, soil INTEGER NOT NULL, moisture INTEGER NOT NULL, waste INTEGER NOT NULL, expense INTEGER NOT NULL, stocked TEXT, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sales(id INTEGER PRIMARY KEY AUTOINCREMENT, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, customer TEXT NOT NULL, phone TEXT NOT NULL DEFAULT '', email TEXT NOT NULL DEFAULT '', product TEXT NOT NULL CHECK(product IN ('shingdana','fada','kacchi_mungfali')), grams INTEGER NOT NULL CHECK(grams>0), rate INTEGER NOT NULL, total INTEGER NOT NULL, actor TEXT NOT NULL, initial_paid INTEGER NOT NULL, voided TEXT, reason TEXT);
CREATE TABLE IF NOT EXISTS payments(id INTEGER PRIMARY KEY AUTOINCREMENT, day TEXT NOT NULL, paid_at TEXT NOT NULL DEFAULT '', kind TEXT NOT NULL CHECK(kind IN ('purchase','sale')), ref INTEGER NOT NULL, amount INTEGER NOT NULL CHECK(amount>0), note TEXT NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS quotes(id INTEGER PRIMARY KEY AUTOINCREMENT, day TEXT NOT NULL, lot INTEGER NOT NULL REFERENCES lots(id), source_purchase INTEGER REFERENCES purchases(id), customer TEXT NOT NULL, phone TEXT NOT NULL DEFAULT '', email TEXT NOT NULL DEFAULT '', product TEXT NOT NULL CHECK(product IN ('shingdana','fada','kacchi_mungfali')), grams INTEGER NOT NULL CHECK(grams>0), rate INTEGER NOT NULL, total INTEGER NOT NULL, notes TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'Draft', sent_at TEXT, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS staff_accounts(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE, phone TEXT NOT NULL DEFAULT '', email TEXT NOT NULL DEFAULT '', address TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS staff_ledger(id INTEGER PRIMARY KEY AUTOINCREMENT, day TEXT NOT NULL, staff_name TEXT NOT NULL, phone TEXT NOT NULL DEFAULT '', email TEXT NOT NULL DEFAULT '', kind TEXT NOT NULL CHECK(kind IN ('received','paid')), amount INTEGER NOT NULL CHECK(amount>0), note TEXT NOT NULL DEFAULT '', actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY AUTOINCREMENT, stamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, actor TEXT NOT NULL, action TEXT NOT NULL, detail TEXT NOT NULL);
'''

PG_SCHEMA='''
CREATE TABLE IF NOT EXISTS users(name TEXT PRIMARY KEY, salt TEXT NOT NULL, hash TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN ('admin','staff')));
CREATE TABLE IF NOT EXISTS lots(id SERIAL PRIMARY KEY);
CREATE TABLE IF NOT EXISTS purchases(id SERIAL PRIMARY KEY, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, supplier TEXT NOT NULL, material TEXT NOT NULL, dana_pct TEXT NOT NULL DEFAULT '', grams BIGINT NOT NULL CHECK(grams>0), rate BIGINT NOT NULL, unit TEXT NOT NULL, base BIGINT NOT NULL, transport BIGINT NOT NULL, total BIGINT NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS transfers(id SERIAL PRIMARY KEY, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, grams BIGINT NOT NULL CHECK(grams>0), machine TEXT NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS production(id SERIAL PRIMARY KEY, transfer INTEGER NOT NULL UNIQUE REFERENCES transfers(id), day TEXT NOT NULL, shingdana BIGINT NOT NULL, fada BIGINT NOT NULL, kacchi_mungfali BIGINT NOT NULL DEFAULT 0, shells BIGINT NOT NULL, soil BIGINT NOT NULL, moisture BIGINT NOT NULL, waste BIGINT NOT NULL, expense BIGINT NOT NULL, stocked TEXT, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sales(id SERIAL PRIMARY KEY, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, customer TEXT NOT NULL, phone TEXT NOT NULL DEFAULT '', email TEXT NOT NULL DEFAULT '', product TEXT NOT NULL CHECK(product IN ('shingdana','fada','kacchi_mungfali')), grams BIGINT NOT NULL CHECK(grams>0), rate BIGINT NOT NULL, total BIGINT NOT NULL, actor TEXT NOT NULL, initial_paid BIGINT NOT NULL, voided TEXT, reason TEXT);
CREATE TABLE IF NOT EXISTS payments(id SERIAL PRIMARY KEY, day TEXT NOT NULL, paid_at TEXT NOT NULL DEFAULT '', kind TEXT NOT NULL CHECK(kind IN ('purchase','sale')), ref INTEGER NOT NULL, amount BIGINT NOT NULL CHECK(amount>0), note TEXT NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS quotes(id SERIAL PRIMARY KEY, day TEXT NOT NULL, lot INTEGER NOT NULL REFERENCES lots(id), source_purchase INTEGER REFERENCES purchases(id), customer TEXT NOT NULL, phone TEXT NOT NULL DEFAULT '', email TEXT NOT NULL DEFAULT '', product TEXT NOT NULL CHECK(product IN ('shingdana','fada','kacchi_mungfali')), grams BIGINT NOT NULL CHECK(grams>0), rate BIGINT NOT NULL, total BIGINT NOT NULL, notes TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'Draft', sent_at TEXT, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS staff_accounts(id SERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE, phone TEXT NOT NULL DEFAULT '', email TEXT NOT NULL DEFAULT '', address TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL DEFAULT TO_CHAR(NOW() AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI:SS'), actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS staff_ledger(id SERIAL PRIMARY KEY, day TEXT NOT NULL, staff_name TEXT NOT NULL, phone TEXT NOT NULL DEFAULT '', email TEXT NOT NULL DEFAULT '', kind TEXT NOT NULL CHECK(kind IN ('received','paid')), amount BIGINT NOT NULL CHECK(amount>0), note TEXT NOT NULL DEFAULT '', actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS audit(id SERIAL PRIMARY KEY, stamp TEXT NOT NULL DEFAULT TO_CHAR(NOW() AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI:SS'), actor TEXT NOT NULL, action TEXT NOT NULL, detail TEXT NOT NULL);
'''

class DictRow:
    def __init__(self,cols,vals): self._cols=cols; self._vals=vals; self._map=dict(zip(cols,vals))
    def __getitem__(self,k): return self._vals[k] if isinstance(k,int) else self._map[k]
    def __iter__(self): return iter(self._vals)
    def __len__(self): return len(self._vals)

class PgCursor:
    def __init__(self,cur,lastrowid=None): self._cur=cur; self.lastrowid=lastrowid
    @property
    def description(self): return self._cur.description
    def _wrap(self,row):
        if row is None: return None
        cols=[d[0] for d in self._cur.description]
        return DictRow(cols,row)
    def fetchone(self): return self._wrap(self._cur.fetchone())
    def fetchall(self):
        cols=[d[0] for d in self._cur.description]
        return [DictRow(cols,r) for r in self._cur.fetchall()]

_PG_POOL=queue.LifoQueue(maxsize=6)

class PgConn:
    def __init__(self,raw): self.raw=raw; self._broken=False
    def __enter__(self): return self
    def __exit__(self,exc_type,exc,tb):
        try:
            if exc_type or self._broken:
                try: self.raw.rollback()
                except Exception: pass
                try: self.raw.close()
                except Exception: pass
            else:
                self.raw.commit()
                try: _PG_POOL.put_nowait((self.raw,time.time()))
                except queue.Full: self.raw.close()
        except Exception:
            try: self.raw.close()
            except Exception: pass
    def execute(self,sql,args=()):
        s=sql.strip()
        if s.upper()=='BEGIN IMMEDIATE':
            cur=self.raw.cursor(); cur.execute('BEGIN'); return PgCursor(cur)
        pg_sql=sql.replace('?','%s')
        upper=s.upper()
        is_ins_id=upper.startswith('INSERT INTO ') and not upper.startswith('INSERT INTO USERS') and 'RETURNING' not in upper
        if is_ins_id and not upper.startswith('INSERT INTO LOTS(ID)'): pg_sql+=' RETURNING id'
        try:
            cur=self.raw.cursor()
            cur.execute(pg_sql,tuple(args))
            lid=cur.fetchone()[0] if (is_ins_id and not upper.startswith('INSERT INTO LOTS(ID)')) else None
            return PgCursor(cur,lid)
        except Exception:
            self._broken=True; raise
    def executescript(self,script):
        cur=self.raw.cursor()
        for stmt in script.split(';'):
            if stmt.strip(): cur.execute(stmt)

def _new_pg_raw():
    u=urlsplit(DATABASE_URL)
    q=parse_qs(u.query)
    sslmode=q.get('sslmode',[''])[0].lower()
    host=u.hostname or 'localhost'
    use_ssl=sslmode!='disable' and (sslmode in ('require','verify-ca','verify-full','prefer') or host not in ('localhost','127.0.0.1'))
    ctx=ssl.create_default_context() if use_ssl else None
    return pgdb.connect(user=unquote(u.username or ''),password=unquote(u.password or ''),host=host,port=u.port or 5432,database=u.path.lstrip('/'),ssl_context=ctx,timeout=15)

def connect():
    if DATABASE_URL:
        if not pgdb: raise RuntimeError('pg8000 is required when DATABASE_URL is set.')
        while True:
            try: raw_c,last_ts=_PG_POOL.get_nowait()
            except queue.Empty: return PgConn(_new_pg_raw())
            if time.time()-last_ts<60:
                return PgConn(raw_c)
            try:
                cur=raw_c.cursor(); cur.execute('SELECT 1'); raw_c.commit()
                return PgConn(raw_c)
            except Exception:
                try: raw_c.close()
                except Exception: pass
    c=sqlite3.connect(DB, timeout=15); c.row_factory=sqlite3.Row; c.execute('PRAGMA foreign_keys=ON'); return c

def password_hash(p,s): return hashlib.pbkdf2_hmac('sha256',p.encode(),bytes.fromhex(s),310000).hex()
def add_user(c,name,pw,role):
    if len(pw)<10: raise ValueError('Password must have at least 10 characters.')
    s=secrets.token_hex(16); c.execute('INSERT INTO users VALUES(?,?,?,?)',(name,s,password_hash(pw,s),role))

def migrate(c):
    pur_cols={r['name'] for r in c.execute('PRAGMA table_info(purchases)')}
    if 'dana_pct' not in pur_cols:
        c.execute("ALTER TABLE purchases ADD COLUMN dana_pct TEXT NOT NULL DEFAULT ''")
    st_cols={r['name'] for r in c.execute('PRAGMA table_info(staff_ledger)')}
    if 'phone' not in st_cols:
        c.execute("ALTER TABLE staff_ledger ADD COLUMN phone TEXT NOT NULL DEFAULT ''")
    if 'email' not in st_cols:
        c.execute("ALTER TABLE staff_ledger ADD COLUMN email TEXT NOT NULL DEFAULT ''")
    pay_cols={r['name'] for r in c.execute('PRAGMA table_info(payments)')}
    if 'paid_at' not in pay_cols:
        c.execute("ALTER TABLE payments ADD COLUMN paid_at TEXT NOT NULL DEFAULT ''")
    prod_cols={r['name'] for r in c.execute('PRAGMA table_info(production)')}
    if 'kacchi_mungfali' not in prod_cols:
        c.execute('ALTER TABLE production ADD COLUMN kacchi_mungfali INTEGER NOT NULL DEFAULT 0')
    sales_sql_row=c.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='sales'").fetchone()
    if sales_sql_row and ('kacchi_mungfali' not in sales_sql_row['sql'] or 'phone' not in sales_sql_row['sql']):
        old_cols={r['name'] for r in c.execute('PRAGMA table_info(sales)')}
        c.execute('PRAGMA foreign_keys=OFF')
        c.execute('CREATE TABLE sales_new(id INTEGER PRIMARY KEY AUTOINCREMENT, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, customer TEXT NOT NULL, phone TEXT NOT NULL DEFAULT "", email TEXT NOT NULL DEFAULT "", product TEXT NOT NULL CHECK(product IN (\'shingdana\',\'fada\',\'kacchi_mungfali\')), grams INTEGER NOT NULL CHECK(grams>0), rate INTEGER NOT NULL, total INTEGER NOT NULL, actor TEXT NOT NULL, initial_paid INTEGER NOT NULL, voided TEXT, reason TEXT)')
        phone_expr='phone' if 'phone' in old_cols else "''"
        email_expr='email' if 'email' in old_cols else "''"
        c.execute(f'INSERT INTO sales_new(id,lot,day,customer,phone,email,product,grams,rate,total,actor,initial_paid,voided,reason) SELECT id,lot,day,customer,{phone_expr},{email_expr},product,grams,rate,total,actor,initial_paid,voided,reason FROM sales')
        c.execute('DROP TABLE sales')
        c.execute('ALTER TABLE sales_new RENAME TO sales')
        c.execute('PRAGMA foreign_keys=ON')

def sync_staff_accounts(c):
    existing={r['name'].strip().lower() for r in rows(c,'SELECT name FROM staff_accounts')}
    for r in rows(c,'SELECT staff_name,phone,email,actor FROM staff_ledger ORDER BY id DESC'):
        nm=r['staff_name'].strip()
        if nm and nm.lower() not in existing:
            c.execute('INSERT INTO staff_accounts(name,phone,email,address,actor) VALUES(?,?,?,?,?)',(nm,r['phone'],r['email'],'',r['actor']))
            existing.add(nm.lower())

def init():
    with connect() as c:
        if DATABASE_URL:
            c.executescript(PG_SCHEMA)
            c.execute("ALTER TABLE purchases ADD COLUMN IF NOT EXISTS dana_pct TEXT NOT NULL DEFAULT ''")
            c.execute("ALTER TABLE staff_ledger ADD COLUMN IF NOT EXISTS phone TEXT NOT NULL DEFAULT ''")
            c.execute("ALTER TABLE staff_ledger ADD COLUMN IF NOT EXISTS email TEXT NOT NULL DEFAULT ''")
            c.execute("ALTER TABLE payments ADD COLUMN IF NOT EXISTS paid_at TEXT NOT NULL DEFAULT ''")
        else:
            c.executescript(SCHEMA)
            migrate(c)
        sync_staff_accounts(c)
        if not c.execute('SELECT 1 FROM users').fetchone():
            env_pw=os.environ.get('ADMIN_PASSWORD','')
            if env_pw:
                add_user(c,os.environ.get('ADMIN_USER','admin').strip().lower() or 'admin',env_pw,'admin')
                return
            if not sys.stdin.isatty():
                raise RuntimeError('Database has no users. Set ADMIN_PASSWORD (min 10 characters) for non-interactive startup.')
            print('First-time setup: create your admin password (minimum 10 characters).')
            while True:
                p=getpass.getpass('Admin password: '); p2=getpass.getpass('Confirm password: ')
                if len(p)>=10 and p==p2: break
                print('Passwords must match and contain at least 10 characters.')
            add_user(c,'admin',p,'admin')

def scalar(c,q,args=()):
    v=c.execute(q,args).fetchone()[0]
    if v is None: return 0
    return int(v) if isinstance(v,Decimal) else v
def rows(c,q,args=()): return c.execute(q,args).fetchall()
def lotno(i): return f'LOT-{i:03d}'
def inv(i): return f'SALE-{i:03d}'
def batch(i): return f'BATCH-{i:03d}'
def purchase_no(i): return f'PUR-{i:03d}'
def quote_no(i): return f'QUO-{i:03d}'
def indian(n):
    s=f'{abs(n):.2f}'; a,b=s.split('.'); tail=a[-3:]; a=a[:-3]; parts=[]
    while a: parts.insert(0,a[-2:]); a=a[:-2]
    return ('−' if n<0 else '')+','.join(parts+[tail])+('.'+b if b!='00' else '')
def money(n): return '₹'+indian(Decimal(n)/100)
def money_pdf(n): return 'Rs.'+indian(Decimal(n)/100).replace('−','-')
def qty(n): return f'{Decimal(n)/100000:,.5f}'.rstrip('0').rstrip('.')+' QTL'
def qtl_str(n): return f'{Decimal(n)/100000:.5f}'.rstrip('0').rstrip('.') or '0'
def rupees_str(n): return f'{Decimal(n)/100:.2f}'.rstrip('0').rstrip('.') or '0'
def esc(x): return html.escape(str(x),quote=True)
def raw(c,l): return scalar(c,'SELECT SUM(grams) FROM purchases WHERE lot=?',(l,))-scalar(c,'SELECT SUM(grams) FROM transfers WHERE lot=?',(l,))
def wip(c,l): return scalar(c,'SELECT SUM(t.grams) FROM transfers t LEFT JOIN production p ON p.transfer=t.id WHERE t.lot=? AND p.id IS NULL',(l,))
def pending(c,l): return scalar(c,'SELECT SUM(t.grams) FROM transfers t JOIN production p ON p.transfer=t.id WHERE t.lot=? AND p.stocked IS NULL',(l,))
def produced(c,l,p):
    assert p in PRODUCTS
    return scalar(c,f'SELECT SUM(p.{p}) FROM production p JOIN transfers t ON t.id=p.transfer WHERE t.lot=? AND p.stocked IS NOT NULL',(l,))
def sold(c,l,p): return scalar(c,'SELECT SUM(grams) FROM sales WHERE lot=? AND product=? AND voided IS NULL',(l,p))
def available(c,l,p): return produced(c,l,p)-sold(c,l,p)
def paid(c,k,i): return scalar(c,'SELECT SUM(amount) FROM payments WHERE kind=? AND ref=?',(k,i))
def _as_int(v): return int(v) if isinstance(v,Decimal) else (v or 0)
def paid_map(c,k):
    return {r[0]:_as_int(r[1]) for r in rows(c,'SELECT ref,SUM(amount) FROM payments WHERE kind=? GROUP BY ref',(k,))}
def load_summary(c):
    lots=[r[0] for r in rows(c,'SELECT id FROM lots ORDER BY id')]
    pur_g={}; pur_cost={}
    for r in rows(c,'SELECT lot,SUM(grams),SUM(total) FROM purchases GROUP BY lot'):
        pur_g[r[0]]=_as_int(r[1]); pur_cost[r[0]]=_as_int(r[2])
    tr_g={r[0]:_as_int(r[1]) for r in rows(c,'SELECT lot,SUM(grams) FROM transfers GROUP BY lot')}
    wip_g={r[0]:_as_int(r[1]) for r in rows(c,'SELECT t.lot,SUM(t.grams) FROM transfers t LEFT JOIN production p ON p.transfer=t.id WHERE p.id IS NULL GROUP BY t.lot')}
    pend_g={r[0]:_as_int(r[1]) for r in rows(c,'SELECT t.lot,SUM(t.grams) FROM transfers t JOIN production p ON p.transfer=t.id WHERE p.stocked IS NULL GROUP BY t.lot')}
    exp_map={r[0]:_as_int(r[1]) for r in rows(c,'SELECT t.lot,SUM(p.expense) FROM production p JOIN transfers t ON t.id=p.transfer GROUP BY t.lot')}
    prod_map={}
    for r in rows(c,'SELECT t.lot,SUM(p.shingdana),SUM(p.fada),SUM(p.kacchi_mungfali) FROM production p JOIN transfers t ON t.id=p.transfer WHERE p.stocked IS NOT NULL GROUP BY t.lot'):
        prod_map[r[0]]={'shingdana':_as_int(r[1]),'fada':_as_int(r[2]),'kacchi_mungfali':_as_int(r[3])}
    sold_map={}; rev_map={}
    for r in rows(c,'SELECT lot,product,SUM(grams),SUM(total) FROM sales WHERE voided IS NULL GROUP BY lot,product'):
        sold_map.setdefault(r[0],{})[r[1]]=_as_int(r[2])
        rev_map[r[0]]=rev_map.get(r[0],0)+_as_int(r[3])
    return {'lots':lots,'pur_g':pur_g,'pur_cost':pur_cost,'tr_g':tr_g,'wip_g':wip_g,'pend_g':pend_g,'exp':exp_map,'prod':prod_map,'sold':sold_map,'rev':rev_map}
def audit(c,a,action,detail): c.execute('INSERT INTO audit(actor,action,detail) VALUES(?,?,?)',(a,action,detail))
def dec(v):
    try: d=Decimal(v)
    except (InvalidOperation,ValueError): raise ValueError('Enter a valid numeric value.')
    if not d.is_finite() or d<0 or d>Decimal('1000000000'): raise ValueError('Numeric value is out of range.')
    return d

def scaled(v,m):
    d=dec(v)*m
    if d!=d.to_integral_value(): raise ValueError('Too many decimal places.')
    return int(d)
def cash(v): return scaled(v,100)
def grams(v,unit='qtl'):
    if unit not in ('kg','qtl'): raise ValueError('Invalid weight/rate unit.')
    return scaled(v,100000 if unit=='qtl' else 1000)
def amount(g,rate,unit): return int((Decimal(g)*rate/(100000 if unit=='qtl' else 1000)).quantize(Decimal('1'),rounding=ROUND_HALF_UP))
def get(f,k,default=''): return f.get(k,[default])[0].strip()
def required(f,k):
    v=get(f,k)
    if not v or len(v)>160: raise ValueError('Please enter a valid '+k+'.')
    return v
def phone_val(f,is_req=True):
    v=get(f,'phone')
    if not v:
        if is_req: raise ValueError('Please enter customer phone number.')
        return ''
    if len(v)>20 or not re.fullmatch(r'[0-9+\-\s()]+',v):
        raise ValueError('Enter a valid phone number (e.g. 9876543210 or +91 9876543210).')
    digits=re.sub(r'\D','',v)
    if len(digits)<10 or len(digits)>13 or len(set(digits))==1:
        raise ValueError('Phone number must contain 10 to 13 valid digits.')
    return v
def email_val(f):
    v=get(f,'email')
    if not v: return ''
    if len(v)>160 or not re.fullmatch(r'[^@\s]+@[^@\s]+\.[^@\s]+',v):
        raise ValueError('Enter a valid email address or leave it blank.')
    return v
def dana_pct_val(f):
    v=get(f,'dana_pct').replace('%','').strip()
    if not v: return ''
    d=dec(v)
    if d>100: raise ValueError('Dana percentage must be between 0 and 100.')
    return f'{d:.2f}'.rstrip('0').rstrip('.') or '0'

def day(f,key='day'):
    d=get(f,key)
    if date.fromisoformat(d).isoformat()!=d: raise ValueError('Invalid date.')
    if d>today_iso(): raise ValueError('Transaction date cannot be in the future.')
    return d

def select_record(c,table,i):
    assert table in ('lots','purchases','transfers','production','sales','payments','quotes','staff_ledger','staff_accounts')
    r=c.execute(f'SELECT * FROM {table} WHERE id=?',(i,)).fetchone()
    if not r: raise ValueError('Record not found.')
    return r

def ensure_lot(c,l):
    if l<1 or l>1000: raise ValueError('Lot number must be between 1 and 1000.')
    if not c.execute('SELECT 1 FROM lots WHERE id=?',(l,)).fetchone():
        c.execute('INSERT INTO lots(id) VALUES(?)',(l,))
        if DATABASE_URL:
            c.execute("SELECT setval(pg_get_serial_sequence('lots','id'), GREATEST((SELECT COALESCE(MAX(id),1) FROM lots),1))")
    return l

def add_payment(c,k,i,d,a,n,actor):
    r=select_record(c,'purchases' if k=='purchase' else 'sales',i)
    if k=='sale' and r['voided']: raise ValueError('This invoice is cancelled.')
    if d<r['day']: raise ValueError('Payment date cannot precede transaction date.')
    if a<=0 or a>r['total']-paid(c,k,i): raise ValueError('Payment must be positive and not greater than remaining balance.')
    tm=datetime.now(IST).strftime('%I:%M %p')
    c.execute('INSERT INTO payments(day,paid_at,kind,ref,amount,note,actor) VALUES(?,?,?,?,?,?,?)',(d,tm,k,i,a,n,actor))

def locked_lots_set(c):
    prod_lots=sorted(r['lot'] for r in rows(c,'SELECT DISTINCT lot FROM transfers'))
    return set(prod_lots[:-2]) if len(prod_lots)>2 else set()

def send_quote_email(q):
    if not q['email']: raise ValueError('Customer email is blank. Edit the quote to add an email address first.')
    host=os.environ.get('SMTP_HOST','').strip()
    user=os.environ.get('SMTP_USER','').strip()
    pw=os.environ.get('SMTP_PASS','')
    sender=os.environ.get('SMTP_FROM','').strip() or user
    port=int(os.environ.get('SMTP_PORT','587') or 587)
    if not host or not user or not pw:
        raise ValueError('Email SMTP is not configured on the server. Set SMTP_HOST, SMTP_PORT, SMTP_USER, SMTP_PASS, and SMTP_FROM in Render Environment Variables.')
    msg=EmailMessage()
    msg['Subject']=f'Groundnut ERP Quote {quote_no(q["id"])} - {PRODUCTS[q["product"]]}'
    msg['From']=sender
    msg['To']=q['email']
    msg.set_content(
        f"Hello {q['customer']},\n\n"
        f"Please find your quotation details below:\n"
        f"Quote No: {quote_no(q['id'])}\n"
        f"Date: {q['day']}\n"
        f"Lot: {lotno(q['lot'])}\n"
        f"Product: {PRODUCTS[q['product']]}\n"
        f"Quantity: {qty(q['grams'])}\n"
        f"Rate: {money_pdf(q['rate'])}/kg\n"
        f"Total Amount: {money_pdf(q['total'])}\n"
        + (f"Phone: {q['phone']}\n" if q['phone'] else '')
        + (f"Notes: {q['notes']}\n" if q['notes'] else '')
        + "\nRegards,\nGroundnut ERP\n"
    )
    if port==465:
        with smtplib.SMTP_SSL(host,port,timeout=15) as s:
            s.login(user,pw); s.send_message(msg)
    else:
        with smtplib.SMTP(host,port,timeout=15) as s:
            s.starttls(); s.login(user,pw); s.send_message(msg)

def require_admin(role):
    if role!='admin': raise ValueError('Only admin can perform this action.')

def parse_production_outputs(f,total_grams):
    keys=('shingdana','fada','kacchi_mungfali','shells','soil','moisture','waste')
    out=[grams(get(f,k,'0')) for k in keys]
    s=sum(out)
    if s<=0: raise ValueError('Enter at least one output quantity.')
    if s>total_grams: raise ValueError('Total output cannot exceed the transferred batch weight.')
    rem=total_grams-s
    if rem: out[6]+=rem
    return out,rem

def action(c,f,user):
    a=user['name']; role=user['role']; op=get(f,'op')
    if op=='purchase':
        d=day(f); supplier=required(f,'supplier'); material=required(f,'material'); dp=dana_pct_val(f); u=get(f,'unit'); g=grams(get(f,'weight'),u); rate=cash(get(f,'rate')); transport=cash(get(f,'transport','0')); payment=cash(get(f,'payment','0'))
        if not g or not rate: raise ValueError('Weight and rate must be positive.')
        base=amount(g,rate,u); total=base+transport
        if payment>total: raise ValueError('Payment cannot exceed purchase cost.')
        l_raw=get(f,'lot','new')
        if l_raw=='new': l=c.execute('INSERT INTO lots DEFAULT VALUES').lastrowid
        else:
            l=ensure_lot(c,int(l_raw))
            if l in locked_lots_set(c): raise ValueError('This lot is locked because newer lots are active in production. Select an available green lot.')
            if scalar(c,'SELECT COUNT(*) FROM purchases WHERE lot=? AND material<>?',(l,material)): raise ValueError('Use the same material name for this lot.')
        i=c.execute('INSERT INTO purchases(lot,day,supplier,material,dana_pct,grams,rate,unit,base,transport,total,actor) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',(l,d,supplier,material,dp,g,rate,u,base,transport,total,a)).lastrowid
        if payment: add_payment(c,'purchase',i,d,payment,'Initial payment',a)
        q_rate=max(1,rate//100 if u=='qtl' else rate)
        q_total=amount(g,q_rate,'kg')
        q_id=c.execute('INSERT INTO quotes(day,lot,source_purchase,customer,phone,email,product,grams,rate,total,notes,status,actor) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',(d,l,i,'Customer (update before sending)','','','shingdana',g,q_rate,q_total,f'Auto-created from {purchase_no(i)} ({lotno(l)})','Draft',a)).lastrowid
        audit(c,a,op,purchase_no(i)+' / '+lotno(l)+' / '+quote_no(q_id))
        return f'Purchase {purchase_no(i)} ({lotno(l)}) saved and draft {quote_no(q_id)} created in Quotes.'
    if op=='edit_purchase':
        require_admin(role); i=int(get(f,'id')); old=select_record(c,'purchases',i)
        d=day(f); supplier=required(f,'supplier'); material=required(f,'material'); dp=dana_pct_val(f); u=get(f,'unit'); g=grams(get(f,'weight'),u); rate=cash(get(f,'rate')); transport=cash(get(f,'transport','0'))
        if not g or not rate: raise ValueError('Weight and rate must be positive.')
        base=amount(g,rate,u); total=base+transport
        if total<paid(c,'purchase',i): raise ValueError('Total cannot be less than already paid amount.')
        min_t=c.execute('SELECT MIN(day) FROM transfers WHERE lot=?',(old['lot'],)).fetchone()[0]
        if min_t and d>min_t: raise ValueError('Purchase date cannot be after transfer date.')
        c.execute('UPDATE purchases SET day=?,supplier=?,material=?,dana_pct=?,grams=?,rate=?,unit=?,base=?,transport=?,total=? WHERE id=?',(d,supplier,material,dp,g,rate,u,base,transport,total,i))
        if raw(c,old['lot'])<0: raise ValueError('Purchase weight cannot be less than already transferred weight.')
        audit(c,a,op,purchase_no(i)); return purchase_no(i)+' updated.'
    if op=='transfer':
        l=int(get(f,'lot')); select_record(c,'lots',l); d=day(f); g=grams(get(f,'weight')); m=required(f,'machine')
        if g<=0 or g>raw(c,l): raise ValueError('Transfer exceeds available raw stock or is zero.')
        if d<scalar(c,'SELECT MAX(day) FROM purchases WHERE lot=?',(l,)): raise ValueError('Transfer date precedes purchase.')
        i=c.execute('INSERT INTO transfers(lot,day,grams,machine,actor) VALUES(?,?,?,?,?)',(l,d,g,m,a)).lastrowid; audit(c,a,op,batch(i)); return 'Transferred to production.'
    if op=='edit_transfer':
        require_admin(role); i=int(get(f,'id')); old=select_record(c,'transfers',i)
        d=day(f); g=grams(get(f,'weight')); m=required(f,'machine')
        if g<=0: raise ValueError('Weight must be positive.')
        if d<scalar(c,'SELECT MAX(day) FROM purchases WHERE lot=?',(old['lot'],)): raise ValueError('Transfer date precedes purchase.')
        prod=c.execute('SELECT * FROM production WHERE transfer=?',(i,)).fetchone()
        if prod:
            if d>prod['day']: raise ValueError('Transfer date cannot be after production date.')
            used_sum=sum(prod[k] for k in ('shingdana','fada','kacchi_mungfali','shells','soil','moisture','waste'))
            if g<used_sum: raise ValueError('Transfer weight cannot be less than recorded production output.')
        c.execute('UPDATE transfers SET day=?,grams=?,machine=? WHERE id=?',(d,g,m,i))
        if raw(c,old['lot'])<0: raise ValueError('Transfer exceeds available raw stock.')
        audit(c,a,op,batch(i)); return batch(i)+' updated.'
    if op=='production':
        i=int(get(f,'transfer')); t=select_record(c,'transfers',i); d=day(f)
        if d<t['day']: raise ValueError('Production date precedes transfer.')
        if scalar(c,'SELECT COUNT(*) FROM production WHERE transfer=?',(i,)): raise ValueError('This batch already has production output.')
        out,rem=parse_production_outputs(f,t['grams'])
        exp=cash(get(f,'expense','0'))
        stocked_val=d if get(f,'stock_now')=='1' else None
        c.execute('INSERT INTO production(transfer,day,shingdana,fada,kacchi_mungfali,shells,soil,moisture,waste,expense,stocked,actor) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',(i,d,*out,exp,stocked_val,a))
        audit(c,a,op,batch(i))
        note=f' (remaining {qty(rem)} added to wastage)' if rem else ''
        return ('Production saved and transferred to finished goods stock'+note+'.') if stocked_val else ('Production saved'+note+'. Transfer to good stock when ready.')
    if op=='edit_production':
        require_admin(role); i=int(get(f,'id')); old=select_record(c,'production',i); t=select_record(c,'transfers',old['transfer']); d=day(f)
        if d<t['day']: raise ValueError('Production date precedes transfer.')
        out,rem=parse_production_outputs(f,t['grams'])
        exp=cash(get(f,'expense','0'))
        stocked_val=old['stocked']
        if stocked_val:
            sd=get(f,'stocked') or stocked_val
            if date.fromisoformat(sd).isoformat()!=sd or sd>today_iso(): raise ValueError('Invalid stock date.')
            if sd<d: raise ValueError('Stock date precedes production.')
            stocked_val=sd
        c.execute('UPDATE production SET day=?,shingdana=?,fada=?,kacchi_mungfali=?,shells=?,soil=?,moisture=?,waste=?,expense=?,stocked=? WHERE id=?',(d,*out,exp,stocked_val,i))
        for p in PROD_COLS:
            if available(c,t['lot'],p)<0: raise ValueError(f'Produced {PRODUCTS[p]} cannot be less than already sold quantity.')
        audit(c,a,op,batch(t['id']))
        return batch(t['id'])+' production updated.'+(f' (remaining {qty(rem)} added to wastage)' if rem else '')
    if op=='stock':
        i=int(get(f,'id')); r=select_record(c,'production',i); d=day(f)
        if r['stocked']: raise ValueError('This batch has already been stocked.')
        if d<r['day']: raise ValueError('Stock date precedes production.')
        c.execute('UPDATE production SET stocked=? WHERE id=?',(d,i)); audit(c,a,op,batch(r['transfer'])); return 'Finished goods stock updated.'
    if op=='sale':
        l=int(get(f,'lot')); select_record(c,'lots',l); p=get(f,'product'); d=day(f); customer=required(f,'customer'); phone=phone_val(f,True); email=email_val(f); u=get(f,'unit','kg')
        if u not in ('kg','qtl'): raise ValueError('Invalid weight/rate unit.')
        g=grams(get(f,'weight'),u); rate_in=cash(get(f,'rate')); payment=cash(get(f,'payment','0'))
        if p not in PRODUCTS or g<=0 or rate_in<=0: raise ValueError('Select product and enter positive weight and rate.')
        if g>available(c,l,p): raise ValueError('Sale exceeds available stock for this lot and product.')
        if d<scalar(c,'SELECT MAX(p.stocked) FROM production p JOIN transfers t ON t.id=p.transfer WHERE t.lot=?',(l,)): raise ValueError('Sale date precedes latest finished-stock transfer for this lot.')
        total=amount(g,rate_in,u)
        rate_kg=int((Decimal(rate_in)/100).quantize(Decimal('1'),rounding=ROUND_HALF_UP)) if u=='qtl' else rate_in
        if payment>total: raise ValueError('Payment cannot exceed invoice total.')
        i=c.execute('INSERT INTO sales(lot,day,customer,phone,email,product,grams,rate,total,actor,initial_paid) VALUES(?,?,?,?,?,?,?,?,?,?,?)',(l,d,customer,phone,email,p,g,rate_kg,total,a,payment)).lastrowid
        if payment: add_payment(c,'sale',i,d,payment,'Initial payment',a)
        audit(c,a,op,inv(i)); return inv(i)+' saved; stock and customer ledger updated.'
    if op=='edit_sale':
        require_admin(role); i=int(get(f,'id')); old=select_record(c,'sales',i)
        if old['voided']: raise ValueError('Cancelled invoices cannot be edited.')
        d=day(f); customer=required(f,'customer'); phone=phone_val(f,True); email=email_val(f); p=get(f,'product'); u=get(f,'unit','kg')
        if u not in ('kg','qtl'): raise ValueError('Invalid weight/rate unit.')
        g=grams(get(f,'weight'),u); rate_in=cash(get(f,'rate'))
        if p not in PRODUCTS or g<=0 or rate_in<=0: raise ValueError('Select product and enter positive weight and rate.')
        total=amount(g,rate_in,u)
        rate_kg=int((Decimal(rate_in)/100).quantize(Decimal('1'),rounding=ROUND_HALF_UP)) if u=='qtl' else rate_in
        if total<paid(c,'sale',i): raise ValueError('Invoice total cannot be less than already received payments.')
        if d<scalar(c,'SELECT MAX(p.stocked) FROM production p JOIN transfers t ON t.id=p.transfer WHERE t.lot=?',(old['lot'],)): raise ValueError('Sale date precedes finished-stock transfer.')
        c.execute('UPDATE sales SET day=?,customer=?,phone=?,email=?,product=?,grams=?,rate=?,total=? WHERE id=?',(d,customer,phone,email,p,g,rate_kg,total,i))
        for chk in {old['product'],p}:
            if available(c,old['lot'],chk)<0: raise ValueError('Sale exceeds available stock for '+PRODUCTS[chk]+'.')
        audit(c,a,op,inv(i)); return inv(i)+' updated.'
    if op=='payment':
        k=get(f,'kind'); i=int(get(f,'ref')); d=day(f); n=required(f,'note')
        if k not in ('purchase','sale'): raise ValueError('Invalid payment type.')
        add_payment(c,k,i,d,cash(get(f,'amount')),n,a); audit(c,a,op,f'{k} #{i}'); return 'Payment recorded.'
    if op=='edit_payment':
        require_admin(role); i=int(get(f,'id')); old=select_record(c,'payments',i)
        d=day(f); amt=cash(get(f,'amount')); n=required(f,'note')
        ref_rec=select_record(c,'purchases' if old['kind']=='purchase' else 'sales',old['ref'])
        if d<ref_rec['day']: raise ValueError('Payment date cannot precede transaction date.')
        if amt<=0: raise ValueError('Payment must be positive.')
        c.execute('UPDATE payments SET day=?,amount=?,note=? WHERE id=?',(d,amt,n,i))
        if paid(c,old['kind'],old['ref'])>ref_rec['total']: raise ValueError('Total payments cannot exceed invoice/purchase total.')
        audit(c,a,op,f'payment #{i}'); return 'Payment updated.'
    if op=='quote':
        l=int(get(f,'lot')); select_record(c,'lots',l); d=day(f); customer=required(f,'customer'); phone=phone_val(f,True); email=email_val(f); p=get(f,'product'); u=get(f,'unit','kg')
        if u not in ('kg','qtl'): raise ValueError('Invalid weight/rate unit.')
        g=grams(get(f,'weight'),u); rate_in=cash(get(f,'rate')); notes=get(f,'notes')
        if p not in PRODUCTS or g<=0 or rate_in<=0: raise ValueError('Select product and enter positive weight and rate.')
        total=amount(g,rate_in,u)
        rate_kg=int((Decimal(rate_in)/100).quantize(Decimal('1'),rounding=ROUND_HALF_UP)) if u=='qtl' else rate_in
        i=c.execute('INSERT INTO quotes(day,lot,customer,phone,email,product,grams,rate,total,notes,status,actor) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',(d,l,customer,phone,email,p,g,rate_kg,total,notes,'Draft',a)).lastrowid
        audit(c,a,op,quote_no(i)); return quote_no(i)+' created.'
    if op=='edit_quote':
        require_admin(role); i=int(get(f,'id')); select_record(c,'quotes',i)
        l=int(get(f,'lot')); select_record(c,'lots',l); d=day(f); customer=required(f,'customer'); phone=phone_val(f,True); email=email_val(f); p=get(f,'product'); u=get(f,'unit','kg')
        if u not in ('kg','qtl'): raise ValueError('Invalid weight/rate unit.')
        g=grams(get(f,'weight'),u); rate_in=cash(get(f,'rate')); notes=get(f,'notes')
        if p not in PRODUCTS or g<=0 or rate_in<=0: raise ValueError('Select product and enter positive weight and rate.')
        total=amount(g,rate_in,u)
        rate_kg=int((Decimal(rate_in)/100).quantize(Decimal('1'),rounding=ROUND_HALF_UP)) if u=='qtl' else rate_in
        c.execute('UPDATE quotes SET day=?,lot=?,customer=?,phone=?,email=?,product=?,grams=?,rate=?,total=?,notes=? WHERE id=?',(d,l,customer,phone,email,p,g,rate_kg,total,notes,i))
        audit(c,a,op,quote_no(i)); return quote_no(i)+' updated.'
    if op=='send_quote':
        i=int(get(f,'id')); q=select_record(c,'quotes',i)
        inline_email=email_val(f)
        if inline_email and inline_email!=q['email']:
            c.execute('UPDATE quotes SET email=? WHERE id=?',(inline_email,i))
            q=select_record(c,'quotes',i)
        send_quote_email(q)
        c.execute('UPDATE quotes SET status=?,sent_at=? WHERE id=?',('Sent',now_stamp(),i))
        audit(c,a,op,quote_no(i)+' -> '+q['email'])
        return quote_no(i)+' emailed to '+q['email']+'.'
    if op=='void':
        require_admin(role)
        i=int(get(f,'id')); s=select_record(c,'sales',i); reason=required(f,'reason')
        if s['voided']: raise ValueError('Invoice already cancelled.')
        if paid(c,'sale',i): raise ValueError('Paid invoices cannot be cancelled in this version; refund and credit-note handling is not implemented.')
        c.execute('UPDATE sales SET voided=?,reason=? WHERE id=?',(today_iso(),reason,i)); audit(c,a,op,inv(i)+': '+reason); return 'Invoice cancelled, stock restored and receivable removed. Enter replacement sale if needed.'
    if op=='staff_account':
        sname=required(f,'staff_name'); phone=phone_val(f,True); email=email_val(f); address=get(f,'address')
        if c.execute('SELECT 1 FROM staff_accounts WHERE LOWER(name)=LOWER(?)',(sname,)).fetchone():
            raise ValueError(f'Account "{sname}" already exists. Click on the name in the list to open its Khata.')
        i=c.execute('INSERT INTO staff_accounts(name,phone,email,address,actor) VALUES(?,?,?,?,?)',(sname,phone,email,address,a)).lastrowid
        audit(c,a,op,f'{sname} #{i}'); return f'Khata created for {sname}.'
    if op=='edit_staff_account':
        require_admin(role); i=int(get(f,'id')); old=select_record(c,'staff_accounts',i)
        sname=required(f,'staff_name'); phone=phone_val(f,True); email=email_val(f); address=get(f,'address')
        dup=c.execute('SELECT id FROM staff_accounts WHERE LOWER(name)=LOWER(?) AND id<>?',(sname,i)).fetchone()
        if dup: raise ValueError(f'Another account named "{sname}" already exists.')
        c.execute('UPDATE staff_accounts SET name=?,phone=?,email=?,address=? WHERE id=?',(sname,phone,email,address,i))
        if old['name']!=sname:
            c.execute('UPDATE staff_ledger SET staff_name=?,phone=?,email=? WHERE LOWER(staff_name)=LOWER(?)',(sname,phone,email,old['name']))
        audit(c,a,op,f'{sname} #{i}'); return f'{sname} details updated.'
    if op=='staff_entry':
        d=day(f); sname=required(f,'staff_name'); phone=get(f,'phone'); email=email_val(f); kind=get(f,'kind'); amt=cash(get(f,'amount')); note=get(f,'note')
        if kind not in ('received','paid'): raise ValueError('Select Received or Send / Paid.')
        if amt<=0: raise ValueError('Amount must be positive.')
        acc=c.execute('SELECT * FROM staff_accounts WHERE LOWER(name)=LOWER(?)',(sname,)).fetchone()
        if acc:
            sname=acc['name']; phone=phone or acc['phone']; email=email or acc['email']
        else:
            phone=phone_val(f,True)
            c.execute('INSERT INTO staff_accounts(name,phone,email,address,actor) VALUES(?,?,?,?,?)',(sname,phone,email,'',a))
        i=c.execute('INSERT INTO staff_ledger(day,staff_name,phone,email,kind,amount,note,actor) VALUES(?,?,?,?,?,?,?,?)',(d,sname,phone,email,kind,amt,note,a)).lastrowid
        audit(c,a,op,f'{sname} ({kind}) #{i}'); return f'Entry saved for {sname}.'
    if op=='edit_staff_entry':
        require_admin(role); i=int(get(f,'id')); old=select_record(c,'staff_ledger',i)
        d=day(f); sname=required(f,'staff_name'); phone=get(f,'phone') or old['phone']; email=email_val(f) or old['email']; kind=get(f,'kind'); amt=cash(get(f,'amount')); note=get(f,'note')
        if kind not in ('received','paid'): raise ValueError('Select Received or Send / Paid.')
        if amt<=0: raise ValueError('Amount must be positive.')
        c.execute('UPDATE staff_ledger SET day=?,staff_name=?,phone=?,email=?,kind=?,amount=?,note=? WHERE id=?',(d,sname,phone,email,kind,amt,note,i))
        audit(c,a,op,f'{sname} ({kind}) #{i}'); return 'Entry updated.'
    if op=='user':
        require_admin(role)
        name=required(f,'name').lower()
        if not name.isascii() or not name.replace('_','').replace('-','').isalnum(): raise ValueError('Use letters, numbers, underscore or hyphen in username.')
        add_user(c,name,get(f,'password'),'staff'); audit(c,a,op,name); return 'Staff account created.'
    if op=='change_password':
        require_admin(role)
        target=required(f,'name').lower()
        if not c.execute('SELECT 1 FROM users WHERE name=?',(target,)).fetchone(): raise ValueError('User not found.')
        pw=get(f,'password'); pw2=get(f,'confirm_password')
        if len(pw)<10: raise ValueError('New password must have at least 10 characters.')
        if pw!=pw2: raise ValueError('New password and confirm password do not match.')
        s_hex=secrets.token_hex(16)
        c.execute('UPDATE users SET salt=?,hash=? WHERE name=?',(s_hex,password_hash(pw,s_hex),target))
        audit(c,a,op,target); return f'Password updated for {target}.'
    raise ValueError('Unknown operation.')

CSS="""*{box-sizing:border-box}html,body{max-width:100%;overflow-x:hidden}body{margin:0;background:#f3f5f0;color:#172d25;font:15px system-ui,sans-serif}body.login-bg{min-height:100vh;background-color:#2b1f14;background-image:linear-gradient(135deg,rgba(24,59,48,.78),rgba(66,43,22,.72)),url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='120' height='120' viewBox='0 0 120 120'%3E%3Cg fill='none' stroke='%23e8c48e' stroke-opacity='0.28' stroke-width='2'%3E%3Cpath d='M22 30c-8-10 4-22 14-14 6 5 10 1 16-4 10-8 22 4 14 14-5 6-1 10 4 16 8 10-4 22-14 14-6-5-10-1-16 4-10 8-22-4-14-14 5-6 1-10-4-16z'/%3E%3Ccircle cx='34' cy='26' r='3' fill='%23e8c48e' fill-opacity='.18'/%3E%3Ccircle cx='50' cy='42' r='3' fill='%23e8c48e' fill-opacity='.18'/%3E%3Cpath d='M82 88c-6-8 3-16 10-10 4 4 8 1 12-3 8-6 16 3 10 10-4 4-1 8 3 12 6 8-3 16-10 10-4-4-8-1-12 3-8 6-16-3-10-10 4-4 1-8-3-12z'/%3E%3Cpath d='M16 94c-5-7 3-15 10-9 5 4 9 0 13-3 7-5 15 3 9 10-4 5 0 9 3 13 5 7-3 15-10 9-5-4-9 0-13 3-7 5-15-3-9-10 4-5 0-9-3-13z'/%3E%3Ccircle cx='96' cy='24' r='2.5' fill='%23e8c48e' fill-opacity='.2'/%3E%3Cpath d='M80 18c8-6 18 2 14 12-2 5-8 8-13 5-5-3-7-12-1-17z'/%3E%3C/g%3E%3C/svg%3E");background-size:auto,140px 140px;display:flex;align-items:center;justify-content:center;padding:16px}a{color:inherit;text-decoration:none}aside{position:fixed;inset:0 auto 0 0;width:240px;background:#183b30;color:#eef6ee;padding:24px 14px;overflow:auto;z-index:50}.brandbar{display:flex;align-items:center;justify-content:space-between;gap:8px}.brand{font-size:23px;font-weight:800;padding:0 12px 26px;letter-spacing:-.7px}.brand small{display:block;color:#a7c1b3;font-size:12px;letter-spacing:0;font-weight:400;margin-top:4px}.menutoggle{display:none;background:#355b49;color:#fff;border:0;border-radius:8px;padding:8px 12px;font-weight:700;cursor:pointer}nav a{display:block;padding:11px 12px;border-radius:8px;color:#cfdfd6;margin:2px 0}nav a:hover,nav .active{background:#355b49;color:#fff}main{margin-left:240px;padding:24px 24px;max-width:calc(100vw - 240px);min-width:0;overflow-x:hidden}header{display:flex;justify-content:space-between;align-items:center;gap:12px;margin-bottom:24px;flex-wrap:wrap}h1{font-size:30px;letter-spacing:-1px;margin:0}h2{font-size:19px;margin:0 0 16px}h3{font-size:16px}.muted,small{color:#647869}.panel,.metric{background:#fff;border:1px solid #dce5dc;border-radius:14px;padding:20px;box-shadow:0 3px 12px #173b3008;margin-bottom:20px;min-width:0}.metrics{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:14px}.metric strong{display:block;font-size:25px;margin-top:9px;letter-spacing:-.6px}.metric{border-top:4px solid #48805c}form.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(175px,1fr));gap:14px;align-items:end}form.grid>*{min-width:0}form.filterbar{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;align-items:end;background:#f7faf6;border:1px solid #dce5dc;border-radius:10px;padding:12px;margin-bottom:14px}label{display:grid;font-size:13px;font-weight:650;gap:6px;min-width:0}label.chk{display:flex;align-items:center;gap:8px;min-height:40px}label.chk input{width:auto;min-height:auto}input,select,button{font:inherit;border-radius:8px;min-height:40px;padding:9px 11px}input,select{width:100%;border:1px solid #cbd8cb;background:#fbfcfa;color:#172d25}button,.btn{background:#246247;color:white;border:0;font-weight:650;cursor:pointer;border-radius:8px;padding:10px 14px;display:inline-block}button:hover,.btn:hover{background:#173e2c}button:disabled{opacity:.6;cursor:wait}.secondary{background:#e6eee5;color:#274435}.danger{background:#a74336}.tablewrap{overflow:auto}table{width:100%;border-collapse:collapse;text-align:left;white-space:nowrap;font-size:13px}th{background:#edf3eb;color:#496452;font-weight:700;padding:12px 10px}td{border-bottom:1px solid #e6ece6;padding:12px 10px}tr:last-child td{border-bottom:0}tr.totals td{background:#eef4ec;font-weight:750;border-top:2px solid #c9d8c9;color:#172d25}.note{background:#eaf4e9;border-left:4px solid #438058;padding:12px 16px;border-radius:8px;margin:0 0 20px}.error{background:#fbeae6;border-color:#b34b3a}.toast{position:fixed;top:20px;right:20px;z-index:200;display:flex;align-items:flex-start;gap:12px;width:min(410px,calc(100vw - 28px));background:#fff;color:#172d25;padding:14px 14px 18px;border-radius:14px;box-shadow:0 16px 40px rgba(23,45,37,.18),0 2px 8px rgba(0,0,0,.06);border:1px solid #d5e5d8;font-size:14px;overflow:hidden;animation:toastIn .28s cubic-bezier(.2,.8,.2,1)}.toast .tic{flex:0 0 32px;height:32px;border-radius:50%;display:flex;align-items:center;justify-content:center;background:#e4f5ea;color:#1b6b3e;font-weight:800;font-size:16px}.toast .tbody{flex:1;min-width:0}.toast .tbody strong{display:block;font-size:13px;color:#1b6b3e;margin-bottom:2px;letter-spacing:.2px}.toast .tbody span{display:block;color:#274435;font-weight:500;line-height:1.35;word-break:break-word}.toast .tbar{position:absolute;left:0;bottom:0;height:3.5px;width:100%;background:#2d9d62;transform-origin:left;animation:toastBar 4.5s linear forwards}.toast.err{border-color:#f0c7c0}.toast.err .tic{background:#fbeae6;color:#b33025}.toast.err .tbody strong{color:#b33025}.toast.err .tbar{background:#c94032}.toast button{min-height:auto;padding:2px 7px;background:transparent;color:#7a8d80;font-size:18px;line-height:1;border-radius:6px}.toast button:hover{color:#172d25;background:#eef3ee}.toast.hide{opacity:0;transform:translateX(20px);transition:all .25s ease}@keyframes toastIn{from{opacity:0;transform:translateX(24px)}to{opacity:1;transform:translateX(0)}}@keyframes toastBar{from{transform:scaleX(1)}to{transform:scaleX(0)}}.m-red strong{color:#b33025}.m-green strong{color:#1b6b3e}.expgrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(230px,1fr));gap:14px;align-items:end;margin-bottom:14px}.kbhero{background:#183b30;border-radius:16px;padding:18px 18px 0;margin-bottom:16px;overflow:hidden}.kbcard{background:#fff;border-radius:14px;overflow:hidden;box-shadow:0 4px 16px rgba(0,0,0,.12)}.kbcols{display:grid;grid-template-columns:1fr 1fr}.kbcol{padding:16px;text-align:center}.kbcol:first-child{border-right:1px solid #e6ece6}.kbcol small{display:block;font-size:13px;color:#647869;font-weight:600;margin-bottom:4px}.kbcol strong{font-size:24px;font-weight:800}.kbfoot{display:grid;grid-template-columns:1fr 1fr;border-top:1px solid #e6ece6;background:#fafcfa}.kbfoot a,.kbfoot button{background:transparent;color:#183b30;font-size:12px;font-weight:800;letter-spacing:.4px;text-transform:uppercase;padding:12px;text-align:center;border:0;border-radius:0;cursor:pointer;display:flex;align-items:center;justify-content:center;gap:6px}.kbfoot a:first-child{border-right:1px solid #e6ece6}.kbfoot a:hover,.kbfoot button:hover{background:#edf3eb}.kbadd{display:none;margin-bottom:16px}.kbadd.open{display:block}.klist{display:grid;gap:0;border:1px solid #e6ece6;border-radius:12px;overflow:hidden;background:#fff}.krow{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:14px 16px;border-bottom:1px solid #eef2ee;background:#fff;transition:background .15s}.krow:last-child{border-bottom:0}.krow:hover{background:#f5faf4}.kleft{display:flex;align-items:center;gap:13px;min-width:0}.kava{flex:0 0 44px;height:44px;border-radius:50%;color:#fff;font-weight:800;font-size:15px;display:flex;align-items:center;justify-content:center}.kmeta{min-width:0}.kmeta b{display:block;font-size:15px;color:#172d25;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.kmeta small{display:block;font-size:12px;color:#647869}.kright{text-align:right;flex-shrink:0}.kamt{font-size:17px;font-weight:800}.ksub{font-size:12px;font-weight:600;color:#647869}.khead{display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:12px;background:#183b30;color:#fff;padding:18px 20px;border-radius:14px;margin-bottom:16px}.khead .kava{background:#355b49;border:2px solid #a7c1b3}.khead b{color:#fff;font-size:19px}.khead small{color:#cfdfd6}.kbal{background:#fff;border:1px solid #dce5dc;border-radius:14px;padding:16px 20px;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:12px;margin-bottom:18px}.kbal strong{font-size:26px}.kentry{display:grid;grid-template-columns:1fr 110px 110px auto;gap:10px;align-items:center;padding:12px 14px;border-bottom:1px solid #e6ece6}.kentry:last-child{border-bottom:0}.kchip{display:inline-block;background:#eef3ee;color:#496452;font-size:11px;font-weight:700;padding:2px 7px;border-radius:6px;margin-top:3px}.kred{background:#b33025!important;white-space:nowrap}.kred:hover{background:#8f241b!important}.kgrn{background:#1b6b3e!important;white-space:nowrap}.kgrn:hover{background:#14502e!important}@media(max-width:760px){.kentry{grid-template-columns:1fr 82px 82px;gap:6px}.kentry .kact{grid-column:1/-1}.kbcol strong{font-size:20px}}.status{font-weight:650;color:#246247}.warning{color:#a25022}.st-red{color:#b33025;font-weight:750;background:#fbeae6;padding:3px 8px;border-radius:6px;display:inline-block}.st-green{color:#1b6b3e;font-weight:750;background:#eaf4e9;padding:3px 8px;border-radius:6px;display:inline-block}.inline{display:flex;gap:8px;align-items:center}.inline input{min-width:130px}.pctbox{display:flex;align-items:stretch;border:1px solid #cbd8cb;border-radius:8px;background:#fbfcfa;overflow:hidden}.pctbox input{border:0;border-radius:0;background:transparent}.pctbox span{display:flex;align-items:center;padding:0 12px;background:#edf3eb;color:#274435;font-weight:750;border-left:1px solid #cbd8cb}.pwbox{display:flex;align-items:stretch;border:1px solid #cbd8cb;border-radius:8px;background:#fbfcfa;overflow:hidden}.pwbox input{border:0;border-radius:0;background:transparent;flex:1;min-width:0}.pwbox button.eye{width:auto!important;min-height:40px;padding:0 12px;background:transparent;color:#496452;border:0;border-left:1px solid #e1eae1;border-radius:0;display:flex;align-items:center;justify-content:center;cursor:pointer}.pwbox button.eye:hover{background:#edf3eb;color:#173e2c}.login{width:100%;max-width:420px;margin:0 auto}.login .panel{background:rgba(255,255,255,.96);backdrop-filter:blur(6px);border:1px solid #e5d4b7;box-shadow:0 20px 50px rgba(0,0,0,.35);padding:28px}.login main{margin:0;padding:0}.login label{margin-bottom:15px}.login button{width:100%}.actions{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:12px}.summary{background:#eaf4e9;border-radius:8px;padding:10px;align-self:stretch;color:#21492f;font-weight:650}.totalsbar{display:flex;flex-wrap:wrap;gap:14px;background:#f4f8f3;border:1px solid #dce5dc;border-radius:8px;padding:10px 14px;margin-bottom:12px;font-size:13px}.totalsbar span b{color:#172d25}.pager{display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px;margin-top:12px;font-size:13px}.pager .pages{display:flex;gap:6px;flex-wrap:wrap}.pager .btn{padding:6px 11px;min-height:auto;font-size:13px}.lotpicker{position:relative}.lotbtn{width:100%;text-align:left;background:#eaf4e9;color:#173e2c;border:1px solid #b8d3be;display:flex;justify-content:space-between;align-items:center}.lotbtn:hover{background:#dcebdd}.lotmenu{display:none;position:absolute;left:0;right:0;top:100%;margin-top:4px;background:#fff;border:1px solid #cbd8cb;border-radius:10px;box-shadow:0 10px 26px #0002;z-index:40;padding:8px}.lotmenu.open{display:block}.lotlist{max-height:230px;overflow:auto;margin-top:6px;display:grid;gap:3px}.lotopt{padding:7px 10px;border-radius:6px;font-size:13px;font-weight:600;display:flex;justify-content:space-between;align-items:center;gap:8px;white-space:nowrap}.lotopt.avail{background:#eaf4e9;color:#1e563b;cursor:pointer}.lotopt.avail:hover{background:#d4ead4}.lotopt.prod{background:#fbeae6;color:#a74336;cursor:not-allowed;opacity:.88}.lotopt.sel{outline:2px solid #246247}.bar{height:10px;background:#e6eee5;border-radius:20px;overflow:hidden}.bar i{display:block;height:100%;background:#548569}.footer{font-size:12px;color:#839184;padding:20px 0}.logout{margin-top:20px}.logout button{background:#355b49;width:100%}@media(max-width:760px){aside{position:sticky;top:0;width:100%;padding:10px 14px;box-shadow:0 2px 10px rgba(0,0,0,.18)}.brand{padding:0;font-size:19px}.brand small{display:none}.menutoggle{display:inline-flex;align-items:center;gap:6px}aside nav,aside .logout{display:none}aside.open nav{display:grid;grid-template-columns:1fr 1fr;gap:6px;margin-top:12px}aside.open .logout{display:block;margin:10px 0 4px}nav a{white-space:normal;text-align:center;font-size:13px;padding:10px 8px;background:#244b3d}nav a.active{background:#48805c}main{margin:0;padding:16px 12px;max-width:100%}h1{font-size:22px}.metrics{grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}.metric{padding:14px}.metric strong{font-size:20px}form.grid{grid-template-columns:1fr}.panel{padding:14px}}@media print{aside,.actions,form,button,header .muted,.pager{display:none}main{margin:0;padding:0}.panel{box-shadow:none}}"""
JS="""function calc(){let f=document.querySelector('[data-calc]');if(!f)return;let n=k=>Number(f.elements[k]?.value||0);if(f.dataset.calc==='purchase'){let t=n('weight')*n('rate')+n('transport');f.querySelector('.summary').textContent='Total ₹'+t.toLocaleString('en-IN',{maximumFractionDigits:2})+'  ·  Due ₹'+(t-n('payment')).toLocaleString('en-IN',{maximumFractionDigits:2});}if(f.dataset.calc==='sale'||f.dataset.calc==='quote'){let o=f.elements.lot?.selectedOptions[0];let u=f.elements.unit?.value||'kg';let stockQtl=o?.dataset[f.elements.product.value];let t=n('weight')*n('rate');let pre='';if(stockQtl!==undefined){let sVal=u==='kg'?(Number(stockQtl)*100):Number(stockQtl);pre='Available '+sVal.toLocaleString('en-IN',{maximumFractionDigits:3})+' '+u.toUpperCase()+'  ·  ';}f.querySelector('.summary').textContent=pre+'Total ₹'+t.toLocaleString('en-IN',{maximumFractionDigits:2})+(f.elements.payment?'  ·  Due ₹'+(t-n('payment')).toLocaleString('en-IN',{maximumFractionDigits:2}):'');}if(f.dataset.calc==='production'){let o=f.elements.transfer?.selectedOptions[0];let inp=Number(o?.dataset.weight||f.dataset.input||0);let t=['shingdana','fada','kacchi_mungfali','shells','soil','moisture','waste'].reduce((s,k)=>s+n(k),0);let rem=inp-t;f.querySelector('.summary').textContent='Input '+inp+' QTL  ·  Entered '+t.toFixed(5)+' QTL'+(rem>0?'  ·  '+rem.toFixed(5)+' QTL auto-added to wastage':'');}}
function initLotPicker(){let p=document.querySelector('[data-lotpicker]');if(!p)return;let btn=p.querySelector('.lotbtn'),menu=p.querySelector('.lotmenu'),inp=p.querySelector('input[name="lot"]'),search=p.querySelector('.lotsearch'),opts=Array.from(p.querySelectorAll('.lotopt'));btn.addEventListener('click',()=>{menu.classList.toggle('open');if(menu.classList.contains('open'))search.focus();});search.addEventListener('input',()=>{let q=search.value.trim().toLowerCase();opts.forEach(o=>{o.style.display=o.dataset.label.toLowerCase().includes(q)?'flex':'none';});});opts.forEach(o=>{o.addEventListener('click',()=>{if(o.dataset.disabled==='1')return;inp.value=o.dataset.val;btn.querySelector('span').textContent=o.dataset.text;opts.forEach(x=>x.classList.remove('sel'));o.classList.add('sel');menu.classList.remove('open');});});document.addEventListener('click',e=>{if(!p.contains(e.target))menu.classList.remove('open');});}
function initFilters(){document.querySelectorAll('form.filterbar').forEach(f=>{f.querySelectorAll('select,input[type="date"]').forEach(el=>el.addEventListener('change',()=>f.submit()));});}
function initMenu(){let b=document.querySelector('.menutoggle'),a=document.querySelector('aside');if(b&&a){b.addEventListener('click',()=>{a.classList.toggle('open');b.textContent=a.classList.contains('open')?'✕ Close':'☰ Menu';});}}
function initEyes(){document.querySelectorAll('.pwbox button.eye').forEach(b=>{b.addEventListener('click',()=>{let inp=b.previousElementSibling;let show=inp.type==='password';inp.type=show?'text':'password';b.setAttribute('aria-label',show?'Hide password':'Show password');b.style.color=show?'#173e2c':'#496452';b.style.background=show?'#eaf4e9':'transparent';});});}
document.addEventListener('click',async e=>{let a=e.target.closest('.pager a.btn');if(!a||e.ctrlKey||e.metaKey||e.shiftKey)return;let panel=a.closest('section.panel');if(!panel)return;e.preventDefault();let panels=Array.from(document.querySelectorAll('main section.panel'));let idx=panels.indexOf(panel);panel.style.opacity='.55';panel.style.pointerEvents='none';try{let res=await fetch(a.href,{credentials:'same-origin'});if(!res.ok)throw new Error('HTTP '+res.status);let doc=new DOMParser().parseFromString(await res.text(),'text/html');let nextPanel=doc.querySelectorAll('main section.panel')[idx];if(!nextPanel)throw new Error('Panel missing');panel.innerHTML=nextPanel.innerHTML;history.replaceState(null,'',a.href);initFilters();}catch(err){location.href=a.href;}finally{panel.style.opacity='';panel.style.pointerEvents='';}});
document.addEventListener('submit',e=>{let f=e.target;if(f.method&&f.method.toLowerCase()==='post'){if(f.dataset.submitting==='1'){e.preventDefault();return false;}if(e.submitter&&e.submitter.name){let h=document.createElement('input');h.type='hidden';h.name=e.submitter.name;h.value=e.submitter.value;f.appendChild(h);}f.dataset.submitting='1';f.querySelectorAll('button[type="submit"],button:not([type])').forEach(b=>{b.disabled=true;b.dataset.orig=b.textContent;b.textContent='Saving...';});}});
function initExportLot(){let s=document.querySelector('#exp_lot'),cb=document.querySelector('#exp_lot_complete'),cli=document.querySelector('#exp_client'),ccb=document.querySelector('#exp_client_complete');if(!s&&!cli)return;const upd=()=>{let lv=s?.value||'',cv=cli?.value||'';document.querySelectorAll('a.exp-csv').forEach(a=>{let base=a.dataset.base,qs=[];if(lv)qs.push('lot='+encodeURIComponent(lv));if(cv)qs.push('client='+encodeURIComponent(cv));a.href=qs.length?base+'&'+qs.join('&'):base;});if(cb){if(lv){let lbl=s.selectedOptions[0]?.textContent||('LOT-'+lv);cb.href='/export?name=lot_complete&lot='+encodeURIComponent(lv);cb.textContent='Download '+lbl+' Complete Data (CSV)';cb.style.display='inline-block';}else{cb.style.display='none';}}if(ccb){if(cv){ccb.href='/export?name=client_complete&client='+encodeURIComponent(cv);ccb.textContent='Download '+cv+' Complete Data (CSV)';ccb.style.display='inline-block';}else{ccb.style.display='none';}}};if(s)s.addEventListener('change',upd);let cp=document.querySelector('[data-clientpicker]');if(cp){let btn=cp.querySelector('.lotbtn'),menu=cp.querySelector('.lotmenu'),search=cp.querySelector('.lotsearch'),opts=Array.from(cp.querySelectorAll('.lotopt'));btn.addEventListener('click',()=>{menu.classList.toggle('open');if(menu.classList.contains('open'))search.focus();});search.addEventListener('input',()=>{let q=search.value.trim().toLowerCase();opts.forEach(o=>{o.style.display=o.dataset.label.toLowerCase().includes(q)?'flex':'none';});});opts.forEach(o=>{o.addEventListener('click',()=>{cli.value=o.dataset.val;btn.querySelector('span').textContent=o.dataset.text;opts.forEach(x=>x.classList.remove('sel'));o.classList.add('sel');menu.classList.remove('open');upd();});});document.addEventListener('click',e=>{if(!cp.contains(e.target))menu.classList.remove('open');});}upd();}
function initStaffPick(){let s=document.querySelector('#staff_pick');if(!s)return;let f=s.closest('form');if(!f)return;s.addEventListener('change',()=>{let o=s.selectedOptions[0];if(s.value){f.elements.staff_name.value=s.value;if(f.elements.phone)f.elements.phone.value=o.dataset.phone||'';if(f.elements.email)f.elements.email.value=o.dataset.email||'';}else{f.elements.staff_name.value='';if(f.elements.phone)f.elements.phone.value='';if(f.elements.email)f.elements.email.value='';}});}
function initToast(){let t=document.querySelector('.toast');if(!t)return;try{let u=new URL(location.href);if(u.searchParams.has('msg')||u.searchParams.has('error')){u.searchParams.delete('msg');u.searchParams.delete('error');history.replaceState(null,'',u.pathname+(u.search?u.search:'')+u.hash);}}catch(e){}let x=t.querySelector('button');const close=()=>{t.classList.add('hide');setTimeout(()=>t.remove(),260);};if(x)x.addEventListener('click',close);setTimeout(close,4500);}
document.addEventListener('input',calc);document.addEventListener('change',calc);document.addEventListener('DOMContentLoaded',()=>{calc();initLotPicker();initFilters();initMenu();initEyes();initExportLot();initStaffPick();initToast();});"""
NAV={'dashboard':'Dashboard / डैशबोर्ड','purchase':'Purchases / खरीद','raw':'Raw Material / कच्चा माल','production':'Production / उत्पादन','stock':'Finished Goods / तैयार माल','sales':'Sales / बिक्री','quotes':'Quotes / कोटेशन','ledger':'Payments & Ledgers','staff':'Staff / स्टाफ खाता','reports':'Profit & Reports','admin':'Administration'}

def hidden(k,v): return f'<input type="hidden" name="{esc(k)}" value="{esc(v)}">'
def field(k,label,typ='text',value='',step='0.01',minimum='0',req=True,extra=''):
    attrs=f' step="{step}" min="{minimum}"' if typ=='number' else ''
    req_attr=' required' if req else ''
    if typ=='password':
        eye='<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z"/><circle cx="12" cy="12" r="3"/></svg>'
        return f'<label>{esc(label)}<div class="pwbox"><input name="{k}" type="password" value="{esc(value)}"{req_attr} {extra}><button type="button" class="eye" aria-label="Show password" title="Show / hide password">{eye}</button></div></label>'
    return f'<label>{esc(label)}<input name="{k}" type="{typ}" value="{esc(value)}"{attrs}{req_attr} {extra}></label>'
def phone_field(value='',label='Customer phone'):
    return field('phone',label,'tel',value,req=True,extra='pattern="[0-9+\\-\\s()]{10,20}" maxlength="20" placeholder="e.g. 9876543210" title="Enter a valid 10 to 13 digit phone number"')
def dana_field(value=''):
    return f'<label>Dana percentage (%)<div class="pctbox"><input name="dana_pct" type="number" step="0.01" min="0" max="100" value="{esc(value)}" placeholder="e.g. 72"><span>%</span></div></label>'
def sel(k,label,options,selected=None):
    opts=[]
    for v,t,attrs in options:
        s_attr=' selected' if selected is not None and str(v)==str(selected) else ''
        opts.append(f'<option value="{esc(v)}" {attrs}{s_attr}>{esc(t)}</option>')
    return f'<label>{esc(label)}<select name="{k}" required>'+''.join(opts)+'</select></label>'
def form(op,csrf,inner,btn,calc='',inline=False,extra_attrs=''):
    stoken=hidden('submit_token',secrets.token_urlsafe(16)) if not inline else hidden('submit_token',secrets.token_urlsafe(16))
    return f'<form method="post" action="/action" autocomplete="off" class="{"inline" if inline else "grid"}" data-calc="{calc}" {extra_attrs}>'+hidden('csrf',csrf)+stoken+hidden('op',op)+inner+f'<button type="submit">{esc(btn)}</button></form>'
def panel(title,body): return '<section class="panel"><h2>'+esc(title)+'</h2>'+body+'</section>'
def table(headers,data,footer_row=None):
    rows_html=''.join('<tr>'+''.join('<td>'+str(v)+'</td>' for v in row)+'</tr>' for row in data) if data else f'<tr><td colspan="{len(headers)}" class="muted">No records yet.</td></tr>'
    if footer_row and data:
        rows_html+='<tr class="totals">'+''.join('<td>'+str(v)+'</td>' for v in footer_row)+'</tr>'
    return '<div class="tablewrap"><table><thead><tr>'+''.join('<th>'+esc(h)+'</th>' for h in headers)+'</tr></thead><tbody>'+rows_html+'</tbody></table></div>'
def metric(label,value): return f'<div class="metric"><span class="muted">{esc(label)}</span><strong>{esc(value)}</strong></div>'
def dt(value=None,k='day',label='Date / तारीख'): return field(k,label,'date',value or today_iso())
def weight(label='Weight (QTL)',value=''): return field('weight',label,'number',value,'0.00001','0.00001')
def payment_field(): return field('payment','Initial payment (₹)','number','0')
def lot_options(c,filter_fn=lambda l:True):
    return [(l,lotno(l),'') for l in [r['id'] for r in rows(c,'SELECT id FROM lots ORDER BY id')] if filter_fn(l)]
def all_lots(c): return [r['id'] for r in rows(c,'SELECT id FROM lots ORDER BY id')]
def status(v): return '<span class="status">'+esc(v)+'</span>'
def due(v): return '<span class="'+('warning' if v else 'status')+'">'+money(v)+'</span>'
def purchase_rows(c): return rows(c,'SELECT * FROM purchases ORDER BY id DESC')
def sales_rows(c): return rows(c,'SELECT * FROM sales ORDER BY id DESC')
def edit_btn(page,i): return f'<a class="btn secondary" href="/{page}?edit={i}">Edit</a>'

def lot_picker_1000(c):
    in_prod=sorted(r['lot'] for r in rows(c,'SELECT DISTINCT lot FROM transfers'))
    locked=set(in_prod[:-2]) if len(in_prod)>2 else set()
    in_prod_set=set(in_prod)
    used_lots={r['lot'] for r in rows(c,'SELECT DISTINCT lot FROM purchases')}
    default_lot=next((n for n in range(1,1001) if n not in locked and n not in in_prod_set and n not in used_lots),None)
    if default_lot is None: default_lot=next((n for n in range(1,1001) if n not in locked),1)
    items=[]
    for n in range(1,1001):
        lbl=lotno(n)
        if n in locked:
            items.append(f'<div class="lotopt prod" data-val="{n}" data-disabled="1" data-label="{lbl} locked" data-text="{lbl}"><span>{lbl}</span><small>Locked</small></div>')
        else:
            tag='In Production' if n in in_prod_set else ('Has purchases' if n in used_lots else 'Available')
            sel_cls=' sel' if n==default_lot else ''
            items.append(f'<div class="lotopt avail{sel_cls}" data-val="{n}" data-disabled="0" data-label="{lbl} {n} {tag}" data-text="{lbl} ({tag})"><span>{lbl}</span><small>{tag}</small></div>')
    def_tag='In Production' if default_lot in in_prod_set else ('Has purchases' if default_lot in used_lots else 'Available')
    return (f'<label>Lot number (1–1000)<div class="lotpicker" data-lotpicker>'
            f'<input type="hidden" name="lot" value="{default_lot}">'
            f'<button type="button" class="lotbtn"><span>{lotno(default_lot)} ({def_tag})</span><small>▼</small></button>'
            f'<div class="lotmenu"><input type="search" class="lotsearch" placeholder="Search lot 1–1000 (e.g. 12 or LOT-012)...">'
            f'<div class="lotlist">{"".join(items)}</div></div></div></label>')

def filter_params(q):
    def _pg(k): return max(1, int(get(q,k,'1'))) if get(q,k,'1').isdigit() else 1
    return {
        'f_lot': get(q,'f_lot'),
        'f_from': get(q,'f_from'),
        'f_to': get(q,'f_to'),
        'f_party': get(q,'f_party'),
        'f_product': get(q,'f_product'),
        'p': _pg('p'),
        'p2': _pg('p2'),
        'p3': _pg('p3'),
    }

def filter_bar(c,page,fp,show_lot=True,show_dates=True,party_label='',show_product=False,lots=None):
    parts=[]
    if show_lot:
        opts=[('', 'All lots', '')]+[(str(l), lotno(l), '') for l in (lots if lots is not None else all_lots(c))]
        s_opts=''.join(f'<option value="{esc(v)}"{" selected" if str(v)==fp["f_lot"] else ""}>{esc(t)}</option>' for v,t,_ in opts)
        parts.append(f'<label>Lot number<select name="f_lot">{s_opts}</select></label>')
    if show_dates:
        parts.append(f'<label>From date<input type="date" name="f_from" value="{esc(fp["f_from"])}"></label>')
        parts.append(f'<label>To date<input type="date" name="f_to" value="{esc(fp["f_to"])}"></label>')
    if party_label:
        parts.append(f'<label>{esc(party_label)}<input type="search" name="f_party" value="{esc(fp["f_party"])}" placeholder="Type to filter..."></label>')
    if show_product:
        p_opts=[('', 'All products')]+[(k,v) for k,v in PRODUCTS.items()]
        s_opts=''.join(f'<option value="{esc(v)}"{" selected" if v==fp["f_product"] else ""}>{esc(t)}</option>' for v,t in p_opts)
        parts.append(f'<label>Product<select name="f_product">{s_opts}</select></label>')
    return (f'<form method="get" action="/{page}" class="filterbar">{"".join(parts)}'
            f'<div class="inline"><button type="submit">Filter</button><a class="btn secondary" href="/{page}">Reset</a></div></form>')

def apply_filters(records,fp,lot_key='lot',day_key='day',party_keys=(),prod_key=None):
    out=[]
    fl=fp['f_lot']; ff=fp['f_from']; ft=fp['f_to']; fpa=fp['f_party'].lower(); fpr=fp['f_product']
    for r in records:
        if fl and lot_key and str(r[lot_key])!=fl: continue
        if ff and day_key and r[day_key]<ff: continue
        if ft and day_key and r[day_key]>ft: continue
        if fpa and party_keys:
            hay=' '.join(str(r[k]) for k in party_keys).lower()
            if fpa not in hay: continue
        if fpr and prod_key and r[prod_key]!=fpr: continue
        out.append(r)
    return out

def paginate(records,page_num):
    total=len(records)
    pages=max(1,(total+PAGE_SIZE-1)//PAGE_SIZE)
    p=min(max(1,page_num),pages)
    start=(p-1)*PAGE_SIZE
    return records[start:start+PAGE_SIZE], p, pages, total

def pager_html(page,fp,p,pages,total,param='p'):
    start=(p-1)*PAGE_SIZE+1 if total else 0
    end=min(p*PAGE_SIZE,total)
    if total<=PAGE_SIZE and p==1:
        return f'<div class="pager"><span class="muted">Showing {start}–{end} of {total} record(s)</span></div>' if total else f'<div class="pager"><span class="muted">Showing 0 of 0 record(s)</span></div>'
    base={k:v for k,v in fp.items() if k!=param and v and not (k in ('p','p2','p3') and v==1)}
    def link(pg,label,active=False,disabled=False):
        if disabled:
            return f'<span class="btn secondary" style="opacity:.45;cursor:default">{esc(label)}</span>'
        qs=urlencode({**base,param:pg})
        cls='btn' if active else 'btn secondary'
        return f'<a class="{cls}" href="/{page}?{qs}">{esc(label)}</a>'
    btns=[link(p-1,'Previous',disabled=(p<=1))]
    if pages<=9:
        pgs=list(range(1,pages+1))
    else:
        pgs=sorted({1,pages,*range(max(1,p-2),min(pages,p+2)+1)})
    prev_pg=0
    for pg in pgs:
        if prev_pg and pg>prev_pg+1:
            btns.append('<span class="muted" style="padding:0 4px">…</span>')
        btns.append(link(pg,str(pg),active=(pg==p)))
        prev_pg=pg
    btns.append(link(p+1,'Next',disabled=(p>=pages)))
    return f'<div class="pager"><span class="muted">Showing {start}–{end} of {total} record(s) (Page {p} of {pages})</span><div class="pages">{"".join(btns)}</div></div>'

def totals_bar(items):
    return '<div class="totalsbar">'+' '.join(f'<span>{esc(k)}: <b>{esc(v)}</b></span>' for k,v in items)+'</div>'

def purchase_table(c,user,fp):
    recs=apply_filters(purchase_rows(c),fp,party_keys=('supplier','material'))
    pm=paid_map(c,'purchase')
    recs=sorted(recs,key=lambda r:(r['total']-pm.get(r['id'],0)==0,-(r['total']-pm.get(r['id'],0)),-r['total'],-r['id']))
    tot_g=sum(r['grams'] for r in recs); tot_base=sum(r['base'] for r in recs); tot_tr=sum(r['transport'] for r in recs)
    tot_amt=sum(r['total'] for r in recs); tot_paid=sum(pm.get(r['id'],0) for r in recs); tot_due=tot_amt-tot_paid
    page_recs,p,pages,total=paginate(recs,fp['p'])
    headers=['Purchase','Date','Lot','Supplier','Material','Dana %','Weight','Rate','Material cost','Transport','Total','Paid','Due']
    if user['role']=='admin': headers.append('Actions')
    data=[]
    for r in page_recs:
        p_amt=pm.get(r['id'],0)
        dp_disp=(esc(r['dana_pct'])+'%') if r['dana_pct'] else '-'
        row=[purchase_no(r['id']),r['day'],lotno(r['lot']),esc(r['supplier']),esc(r['material']),dp_disp,qty(r['grams']),money(r['rate'])+'/'+r['unit'],money(r['base']),money(r['transport']),money(r['total']),money(p_amt),due(r['total']-p_amt)]
        if user['role']=='admin': row.append(edit_btn('purchase',r['id']))
        data.append(row)
    f_row=['Total ('+str(total)+')','','','','','',qty(tot_g),'',money(tot_base),money(tot_tr),money(tot_amt),money(tot_paid),due(tot_due)]
    if user['role']=='admin': f_row.append('')
    bar=filter_bar(c,'purchase',fp,party_label='Supplier / Material')
    tbar=totals_bar([('Records',total),('Total Qty',qty(tot_g)),('Material Cost',money(tot_base)),('Transport',money(tot_tr)),('Total Amount',money(tot_amt)),('Paid',money(tot_paid)),('Due',money(tot_due))])
    return bar+tbar+table(headers,data,f_row)+pager_html('purchase',fp,p,pages,total)

def stock_table(c,fp=None,sm=None,page_name='stock'):
    sm=sm or load_summary(c)
    all_rows=[]
    for l in sm['lots']:
        for p in PROD_COLS:
            pr=sm['prod'].get(l,{}).get(p,0); sl=sm['sold'].get(l,{}).get(p,0)
            if pr or sl: all_rows.append([l,p,pr,sl,pr-sl])
    if fp:
        all_rows=[r for r in all_rows if (not fp['f_lot'] or str(r[0])==fp['f_lot']) and (not fp['f_product'] or r[1]==fp['f_product'])]
    all_rows.sort(key=lambda r:(r[4]==0,-r[4],-r[2],r[0]))
    tot_rec=sum(r[2] for r in all_rows); tot_sol=sum(r[3] for r in all_rows); tot_av=sum(r[4] for r in all_rows)
    if fp:
        page_rows,pg,pages,total=paginate(all_rows,fp['p'])
        p_html=pager_html(page_name,fp,pg,pages,total)
    else:
        page_rows=all_rows; p_html=''
    disp=[[lotno(r[0]),PRODUCTS[r[1]],qty(r[2]),qty(r[3]),status(qty(r[4]))] for r in page_rows]
    f_row=['Total','',qty(tot_rec),qty(tot_sol),status(qty(tot_av))]
    return table(['Lot','Product','Received','Sold','Available'],disp,f_row)+p_html

def sales_table(c,user,csrf,fp):
    recs=apply_filters(sales_rows(c),fp,party_keys=('customer','phone','email'),prod_key='product')
    pm=paid_map(c,'sale')
    recs=sorted(recs,key=lambda r:(1 if r['voided'] else 0,0 if (not r['voided'] and r['total']-pm.get(r['id'],0)>0) else 1,-(0 if r['voided'] else r['total']-pm.get(r['id'],0)),-r['total'],-r['id']))
    active=[r for r in recs if not r['voided']]
    tot_g=sum(r['grams'] for r in active); tot_amt=sum(r['total'] for r in active)
    tot_paid=sum(pm.get(r['id'],0) for r in active); tot_bal=tot_amt-tot_paid
    page_recs,p,pages,total=paginate(recs,fp['p'])
    data=[]
    for r in page_recs:
        i=r['id']; pd=pm.get(i,0)
        contact=esc(r['phone'] or '-')+(f'<br><small>{esc(r["email"])}</small>' if r['email'] else '')
        controls=[f'<a class="btn secondary" href="/invoice?id={i}">Invoice</a>']
        if user['role']=='admin' and not r['voided']:
            controls.append(edit_btn('sales',i))
            if not pd:
                controls.append(form('void',csrf,hidden('id',i)+field('reason','Cancellation reason'),'Cancel',inline=True))
        data.append([inv(i),r['day'],esc(r['customer']),contact,lotno(r['lot']),PRODUCTS[r['product']],qty(r['grams']),money(r['rate'])+'/kg',money(r['total']),money(r['initial_paid']),money(r['total']-r['initial_paid']),money(pd),money(r['total']-pd),esc('Cancelled: '+r['reason']) if r['voided'] else status('Active'),'<div class="inline">'+''.join(controls)+'</div>'])
    f_row=['Total (Active '+str(len(active))+')','','','','','',qty(tot_g),'',money(tot_amt),'','',money(tot_paid),money(tot_bal),'','']
    bar=filter_bar(c,'sales',fp,party_label='Customer / Phone',show_product=True)
    tbar=totals_bar([('Matching Records',total),('Active Qty',qty(tot_g)),('Total Sales',money(tot_amt)),('Received',money(tot_paid)),('Balance',money(tot_bal))])
    return bar+tbar+table(['Invoice','Date','Customer','Contact','Lot','Product','Weight','Rate','Total','Initial receipt','Initial credit','Total received','Balance*','Status','Actions'],data,f_row)+pager_html('sales',fp,p,pages,total)+'<small>* Cancelled invoices are excluded from totals, outstanding balances, and reports.</small>'

def ledger(c,k,fp=None,param='p2'):
    rec=purchase_rows(c) if k=='purchase' else [r for r in sales_rows(c) if not r['voided']]; name='supplier' if k=='purchase' else 'customer'; agg={}
    pm=paid_map(c,k)
    for r in rec:
        a=agg.setdefault(r[name],[0,0]); a[0]+=r['total']; a[1]+=pm.get(r['id'],0)
    tot_a=sum(v[0] for v in agg.values()); tot_p=sum(v[1] for v in agg.values())
    f_row=['Total',money(tot_a),money(tot_p),due(tot_a-tot_p)]
    ordered=sorted(agg.items(),key=lambda kv:(kv[1][0]-kv[1][1]==0,-(kv[1][0]-kv[1][1]),kv[0].lower()))
    if fp:
        page_ord,pg,pages,total=paginate(ordered,fp[param])
        p_html=pager_html('ledger',fp,pg,pages,total,param)
    else:
        page_ord=ordered; p_html=''
    return rec,pm,table([name.title(),'Total','Paid / received','Outstanding'],[[f'<a style="font-weight:700;color:#1b6b3e;text-decoration:underline" href="/ledger?{urlencode({"party_kind":k,"party":n})}">{esc(n)}</a>',money(v[0]),money(v[1]),due(v[0]-v[1])] for n,v in page_ord],f_row)+p_html

def report_rows(c,sm=None):
    sm=sm or load_summary(c); out=[]
    for l in sm['lots']:
        cost=sm['pur_cost'].get(l,0); exp=sm['exp'].get(l,0); rev=sm['rev'].get(l,0)
        rem_raw=sm['pur_g'].get(l,0)-sm['tr_g'].get(l,0)
        rem_av=sum(sm['prod'].get(l,{}).get(p,0)-sm['sold'].get(l,{}).get(p,0) for p in PROD_COLS)
        remaining=rem_raw+sm['wip_g'].get(l,0)+sm['pend_g'].get(l,0)+rem_av
        out.append((l,cost,exp,rev,remaining,rev-cost-exp))
    return out

def render(c,page,user,csrf,q=None):
    ls=all_lots(c); body=''; q=q or {}; is_admin=user['role']=='admin'
    fp=filter_params(q)
    edit_id=int(get(q,'edit')) if is_admin and get(q,'edit').isdigit() else None
    if page=='dashboard':
        sm=load_summary(c); ls=sm['lots']
        pur=sum(sm['pur_cost'].values()); pay=sum(paid_map(c,'purchase').values())
        rev=sum(sm['rev'].values()); rec=sum(paid_map(c,'sale').values())
        raw_tot=sum(sm['pur_g'].get(l,0)-sm['tr_g'].get(l,0) for l in ls)
        inprod_tot=sum(sm['wip_g'].get(l,0)+sm['pend_g'].get(l,0) for l in ls)
        av={p:sum(sm['prod'].get(l,{}).get(p,0)-sm['sold'].get(l,{}).get(p,0) for l in ls) for p in PROD_COLS}
        metrics=[('Raw stock',qty(raw_tot)),('In production',qty(inprod_tot)),('Shingdana ready',qty(av['shingdana'])),('Fada ready',qty(av['fada'])),('Small peanuts ready',qty(av['kacchi_mungfali'])),('Total purchases',money(pur)),('Total sales',money(rev)),('Supplier payable',money(pur-pay)),('Customer receivable',money(rev-rec))]
        body='<div class="metrics">'+''.join(metric(k,v) for k,v in metrics)+'</div>'
        body+=panel('Quick actions','<div class="actions"><a class="btn" href="/purchase">+ New purchase</a><a class="btn" href="/raw">Shift to production</a><a class="btn" href="/sales">+ New sale</a><a class="btn" href="/quotes">Quotes</a><a class="btn secondary" href="/export?name=dashboard_pdf">Download PDF</a></div>')
        body+=panel('Finished goods by lot',filter_bar(c,'dashboard',fp,show_dates=False,show_product=True,lots=ls)+stock_table(c,fp,sm,'dashboard'))
    elif page=='purchase':
        if edit_id:
            r=select_record(c,'purchases',edit_id)
            w_val=qtl_str(r['grams']) if r['unit']=='qtl' else f'{Decimal(r["grams"])/1000:.3f}'.rstrip('0').rstrip('.')
            body+=panel('Edit '+purchase_no(r['id']),form('edit_purchase',csrf,hidden('id',r['id'])+dt(r['day'])+field('supplier','Supplier name / व्यक्ति का नाम','text',r['supplier'])+field('material','Material','text',r['material'])+dana_field(r['dana_pct'])+sel('unit','Weight and rate unit',[('qtl','QTL / ₹ per quintal',''),('kg','KG / ₹ per kg','')],r['unit'])+weight('Weight in selected unit',w_val)+field('rate','Purchase rate (₹)','number',rupees_str(r['rate']))+field('transport','Transport / other purchase cost (₹)','number',rupees_str(r['transport']))+'<a class="btn secondary" href="/purchase">Cancel</a>','Save changes'))
        body+=panel('New purchase / नई खरीद',form('purchase',csrf,dt()+lot_picker_1000(c)+field('supplier','Supplier name / व्यक्ति का नाम')+field('material','Material','text','Groundnut / मूंगफली')+dana_field()+sel('unit','Weight and rate unit',[('qtl','QTL / ₹ per quintal',''),('kg','KG / ₹ per kg','')])+weight('Weight in selected unit')+field('rate','Purchase rate (₹)','number')+field('transport','Transport / other purchase cost (₹)','number','0')+payment_field()+'<div class="summary"></div>','Save purchase','purchase'))+panel('Purchase register',purchase_table(c,user,fp))
    elif page=='raw':
        if edit_id:
            r=select_record(c,'transfers',edit_id)
            body+=panel('Edit '+batch(r['id']),form('edit_transfer',csrf,hidden('id',r['id'])+dt(r['day'])+weight('Weight (QTL)',qtl_str(r['grams']))+field('machine','Machine / shift','text',r['machine'])+'<a class="btn secondary" href="/raw">Cancel</a>','Save changes'))
        sm=load_summary(c); ls=sm['lots']
        data=[]; tot_g=tot_used=0
        raw_items=[]
        for l in ls:
            if fp['f_lot'] and str(l)!=fp['f_lot']: continue
            g=sm['pur_g'].get(l,0); used=sm['tr_g'].get(l,0)
            tot_g+=g; tot_used+=used
            raw_items.append((l,g,used,g-used))
        raw_items.sort(key=lambda x:(x[3]==0,-x[3],-x[1],x[0]))
        for l,g,used,rem in raw_items:
            data.append([lotno(l),qty(g),qty(used),status(qty(rem)),f'<div class="bar"><i style="width:{100*used/g if g else 0:.1f}%"></i></div>'])
        raw_opts=[(l,lotno(l)+' · '+qty(sm['pur_g'].get(l,0)-sm['tr_g'].get(l,0)),'') for l in ls if sm['pur_g'].get(l,0)-sm['tr_g'].get(l,0)>0]
        raw_opts.sort(key=lambda x:-(sm['pur_g'].get(x[0],0)-sm['tr_g'].get(x[0],0)))
        page_data,pd_p,pd_pages,pd_total=paginate(data,fp['p2'])
        body+=panel('Shift to production / प्रोडक्शन में भेजें',form('transfer',csrf,dt()+sel('lot','Available raw lot',raw_opts)+weight()+field('machine','Machine / shift'),'Shift to production'))+panel('Raw material register',table(['Lot','Purchased','Shifted','Remaining','Processed share'],page_data,['Total',qty(tot_g),qty(tot_used),status(qty(tot_g-tot_used)),''])+pager_html('raw',fp,pd_p,pd_pages,pd_total,'p2'))
        trs=apply_filters(rows(c,'SELECT * FROM transfers ORDER BY grams DESC, id DESC'),fp,party_keys=('machine',))
        tot_tr=sum(tr['grams'] for tr in trs)
        page_trs,p,pages,total=paginate(trs,fp['p'])
        t_headers=['Batch','Lot','Date','Weight','Machine']
        if is_admin: t_headers.append('Actions')
        t_data=[]
        for tr in page_trs:
            row=[batch(tr['id']),lotno(tr['lot']),tr['day'],qty(tr['grams']),esc(tr['machine'])]
            if is_admin: row.append(edit_btn('raw',tr['id']))
            t_data.append(row)
        tf_row=['Total ('+str(total)+')','','',qty(tot_tr),'']
        if is_admin: tf_row.append('')
        body+=panel('Transfer history',filter_bar(c,'raw',fp,party_label='Machine / shift',lots=ls)+totals_bar([('Records',total),('Total Shifted Qty',qty(tot_tr))])+table(t_headers,t_data,tf_row)+pager_html('raw',fp,p,pages,total))
    elif page=='production':
        if edit_id:
            r=select_record(c,'production',edit_id); tr=select_record(c,'transfers',r['transfer'])
            prod_fields=''.join(field(k,label+' (QTL)','number',qtl_str(r[k]),'0.00001') for k,label in [('shingdana','Shingdana'),('fada','Fada'),('kacchi_mungfali','Small peanuts (Kacchi mungfali)'),('shells','Shells / छिलका'),('soil','Soil / मिट्टी'),('moisture','Moisture / नमी'),('waste','Other wastage')])
            stock_fld=dt(r['stocked'],'stocked','Stocked date') if r['stocked'] else ''
            body+=panel('Edit '+batch(r['transfer'])+' production',form('edit_production',csrf,hidden('id',r['id'])+dt(r['day'])+prod_fields+field('expense','Processing expenses (₹)','number',rupees_str(r['expense']))+stock_fld+'<div class="summary"></div><a class="btn secondary" href="/production">Cancel</a>','Save changes','production',extra_attrs=f'data-input="{tr["grams"]/100000}"'))
        ts=rows(c,'SELECT t.* FROM transfers t LEFT JOIN production p ON p.transfer=t.id WHERE p.id IS NULL ORDER BY t.grams DESC, t.id DESC')
        opts=[(t['id'],batch(t['id'])+' · '+lotno(t['lot'])+' · '+qty(t['grams']),f'data-weight="{t["grams"]/100000}"') for t in ts]
        out_fields=''.join(field(k,label+' (QTL)','number','0','0.00001') for k,label in [('shingdana','Shingdana'),('fada','Fada'),('kacchi_mungfali','Small peanuts (Kacchi mungfali)'),('shells','Shells / छिलका'),('soil','Soil / मिट्टी'),('moisture','Moisture / नमी'),('waste','Other wastage')])
        chk='<label class="chk"><input type="checkbox" name="stock_now" value="1" checked>Immediately transfer finished goods to stock</label>'
        body+=panel('Record batch output / उत्पादन एंट्री',form('production',csrf,dt()+sel('transfer','Production batch',opts)+out_fields+field('expense','Processing expenses (₹)','number','0')+chk+'<div class="summary"></div>','Save output','production'))
        page_ts,ts_p,ts_pages,ts_total=paginate(ts,fp['p2'])
        body+=panel('Awaiting processing',table(['Batch','Lot','Date','Input','Machine'],[[batch(t['id']),lotno(t['lot']),t['day'],qty(t['grams']),esc(t['machine'])] for t in page_ts])+pager_html('production',fp,ts_p,ts_pages,ts_total,'p2'))
        all_prod=apply_filters(rows(c,'SELECT p.*,t.lot,t.grams,t.machine FROM production p JOIN transfers t ON t.id=p.transfer ORDER BY t.grams DESC, p.id DESC'),fp,party_keys=('machine',))
        sums={k:sum(r[k] for r in all_prod) for k in ('grams','shingdana','fada','kacchi_mungfali','shells','soil','moisture','waste','expense')}
        page_prod,p,pages,total=paginate(all_prod,fp['p'])
        data=[]
        for r in page_prod:
            control=status('Stocked '+r['stocked']) if r['stocked'] else form('stock',csrf,hidden('id',r['id'])+dt(),'Transfer to good stock',inline=True)
            if is_admin: control=f'<div class="inline">{control}{edit_btn("production",r["id"])}</div>'
            data.append([batch(r['transfer']),lotno(r['lot']),r['day'],esc(r['machine']),qty(r['grams']),*[qty(r[k]) for k in ('shingdana','fada','kacchi_mungfali','shells','soil','moisture','waste')],money(r['expense']),control])
        f_row=['Total ('+str(total)+')','','','',qty(sums['grams']),*[qty(sums[k]) for k in ('shingdana','fada','kacchi_mungfali','shells','soil','moisture','waste')],money(sums['expense']),'']
        tbar=totals_bar([('Batches',total),('Input',qty(sums['grams'])),('Shingdana',qty(sums['shingdana'])),('Fada',qty(sums['fada'])),('Small peanuts',qty(sums['kacchi_mungfali'])),('Expense',money(sums['expense']))])
        body+=panel('Production history',filter_bar(c,'production',fp,party_label='Machine / shift')+tbar+table(['Batch','Lot','Date','Machine','Input','Shingdana','Fada','Small peanuts','Shells','Soil','Moisture','Waste','Expense','Status / action'],data,f_row)+pager_html('production',fp,p,pages,total))
    elif page=='stock':
        sm=load_summary(c); ls=sm['lots']
        av={p:sum(sm['prod'].get(l,{}).get(p,0)-sm['sold'].get(l,{}).get(p,0) for l in ls) for p in PROD_COLS}
        body='<div class="metrics">'+''.join(metric(PRODUCTS[p],qty(av[p])) for p in PROD_COLS)+'</div>'+panel('Lot-wise finished goods register',filter_bar(c,'stock',fp,show_dates=False,show_product=True,lots=ls)+stock_table(c,fp,sm,'stock'))+'<div class="actions"><a class="btn" href="/sales">Create sale</a><a class="btn secondary" href="/quotes">Create quote</a></div>'
    elif page=='sales':
        sm=load_summary(c); ls=sm['lots']
        if edit_id:
            r=select_record(c,'sales',edit_id)
            if not r['voided']:
                body+=panel('Edit '+inv(r['id']),form('edit_sale',csrf,hidden('id',r['id'])+dt(r['day'])+field('customer','Customer name','text',r['customer'])+phone_field(r['phone'])+field('email','Customer email (optional)','email',r['email'],req=False)+sel('product','Product',[(p,n,'') for p,n in PRODUCTS.items()],r['product'])+sel('unit','Weight and rate unit',[('qtl','QTL / ₹ per quintal',''),('kg','KG / ₹ per kg','')],'kg')+weight('Weight in selected unit',f'{Decimal(r["grams"])/1000:.3f}'.rstrip('0').rstrip('.'))+field('rate','Sale rate (₹ in selected unit)','number',rupees_str(r['rate']))+'<a class="btn secondary" href="/sales">Cancel</a>','Save changes'))
        def av_lp(l,p): return sm['prod'].get(l,{}).get(p,0)-sm['sold'].get(l,{}).get(p,0)
        opts=[(l,lotno(l)+' · Shingdana '+qty(av_lp(l,'shingdana'))+' · Fada '+qty(av_lp(l,'fada'))+' · Small '+qty(av_lp(l,'kacchi_mungfali')),' '.join(f'data-{p}="{av_lp(l,p)/100000}"' for p in PROD_COLS)) for l in ls if any(av_lp(l,p)>0 for p in PROD_COLS)]
        body+=panel('New sale / नई बिक्री',form('sale',csrf,dt()+field('customer','Customer name')+phone_field()+field('email','Customer email (optional)','email','',req=False)+sel('lot','Lot number',opts)+sel('product','Product',[(p,n,'') for p,n in PRODUCTS.items()])+sel('unit','Weight and rate unit',[('qtl','QTL / ₹ per quintal',''),('kg','KG / ₹ per kg','')],'qtl')+weight('Weight in selected unit')+field('rate','Sale rate (₹ in selected unit)','number')+payment_field()+'<div class="summary"></div>','Save sale','sale'))+panel('Sales history',sales_table(c,user,csrf,fp))
    elif page=='quotes':
        if edit_id:
            r=select_record(c,'quotes',edit_id)
            body+=panel('Edit '+quote_no(r['id']),form('edit_quote',csrf,hidden('id',r['id'])+dt(r['day'])+sel('lot','Lot number',lot_options(c),r['lot'])+field('customer','Customer name','text',r['customer'])+phone_field(r['phone'])+field('email','Customer email (optional)','email',r['email'],req=False)+sel('product','Product',[(p,n,'') for p,n in PRODUCTS.items()],r['product'])+sel('unit','Weight and rate unit',[('qtl','QTL / ₹ per quintal',''),('kg','KG / ₹ per kg','')],'kg')+weight('Weight in selected unit',f'{Decimal(r["grams"])/1000:.3f}'.rstrip('0').rstrip('.'))+field('rate','Rate (₹ in selected unit)','number',rupees_str(r['rate']))+field('notes','Notes (optional)','text',r['notes'],req=False)+'<a class="btn secondary" href="/quotes">Cancel</a>','Save changes'))
        body+=panel('Create quote / नया कोटेशन',form('quote',csrf,dt()+sel('lot','Lot number',lot_options(c))+field('customer','Customer name')+phone_field()+field('email','Customer email (optional)','email','',req=False)+sel('product','Product',[(p,n,'') for p,n in PRODUCTS.items()])+sel('unit','Weight and rate unit',[('qtl','QTL / ₹ per quintal',''),('kg','KG / ₹ per kg','')],'qtl')+weight('Weight in selected unit')+field('rate','Rate (₹ in selected unit)','number')+field('notes','Notes (optional)','text','',req=False)+'<div class="summary"></div>','Save quote','quote'))
        q_recs=apply_filters(rows(c,'SELECT * FROM quotes ORDER BY total DESC, id DESC'),fp,party_keys=('customer','phone','email','notes'),prod_key='product')
        tot_g=sum(r['grams'] for r in q_recs); tot_amt=sum(r['total'] for r in q_recs)
        page_q,p,pages,total=paginate(q_recs,fp['p'])
        q_data=[]
        for r in page_q:
            i=r['id']
            send_form=form('send_quote',csrf,hidden('id',i)+(field('email','','email',r['email'],req=True) if not r['email'] else ''),'Send Quote',inline=True)
            acts=[f'<a class="btn secondary" href="/quote?id={i}">View</a>']
            if is_admin: acts.append(edit_btn('quotes',i))
            acts.append(send_form)
            st=status('Sent'+(f' ({r["sent_at"]})' if r['sent_at'] else '')) if r['status']=='Sent' else esc(r['status'])
            q_data.append([quote_no(i),r['day'],lotno(r['lot']),esc(r['customer']),esc(r['phone'] or '-'),esc(r['email'] or '-'),PRODUCTS[r['product']],qty(r['grams']),money(r['rate'])+'/kg',money(r['total']),st,'<div class="inline">'+''.join(acts)+'</div>'])
        qf_row=['Total ('+str(total)+')','','','','','','',qty(tot_g),'',money(tot_amt),'','']
        body+=panel('Quotes register',filter_bar(c,'quotes',fp,party_label='Customer / Phone',show_product=True)+totals_bar([('Quotes',total),('Total Qty',qty(tot_g)),('Total Amount',money(tot_amt))])+table(['Quote','Date','Lot','Customer','Phone','Email','Product','Weight','Rate','Total','Status','Actions'],q_data,qf_row)+pager_html('quotes',fp,p,pages,total))
    elif page=='ledger':
        p_info={r['id']:r for r in rows(c,'SELECT id,lot,supplier,total,day FROM purchases')}
        s_info={r['id']:r for r in rows(c,'SELECT id,lot,customer,total,day,voided FROM sales')}
        aud_pay={}
        aud_init={}
        for ar in rows(c,"SELECT stamp,action,detail FROM audit WHERE action IN ('payment','purchase','sale') ORDER BY id ASC"):
            try:
                utc_dt=datetime.strptime(str(ar['stamp'])[:19],'%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
                ist_tm=utc_dt.astimezone(IST).strftime('%I:%M %p')
            except Exception:
                continue
            if ar['action']=='payment':
                aud_pay.setdefault(ar['detail'],[]).append(ist_tm)
            elif ar['action'] in ('purchase','sale'):
                key=ar['detail'].split(' / ')[0].strip()
                aud_init[key]=ist_tm
        pay_seen={}
        pay_fallback={}
        for pr in rows(c,'SELECT id,kind,ref,paid_at,note FROM payments ORDER BY id ASC'):
            if pr['paid_at']:
                pay_fallback[pr['id']]=pr['paid_at']
            else:
                if pr['note']=='Initial payment':
                    rk=purchase_no(pr['ref']) if pr['kind']=='purchase' else inv(pr['ref'])
                    if rk in aud_init: pay_fallback[pr['id']]=aud_init[rk]
                else:
                    ak=f"{pr['kind']} #{pr['ref']}"
                    idx_a=pay_seen.get(ak,0)
                    pay_seen[ak]=idx_a+1
                    lst=aud_pay.get(ak,[])
                    if idx_a<len(lst): pay_fallback[pr['id']]=lst[idx_a]
        def fmt_dt(r):
            tm=r['paid_at'] or pay_fallback.get(r['id'],'')
            return f"{r['day']} - {tm}" if tm else r['day']
        def pay_party(r):
            if r['kind']=='purchase':
                ref=p_info.get(r['ref'])
                return (ref['supplier'],ref['lot']) if ref else ('-',None)
            ref=s_info.get(r['ref'])
            return (ref['customer'],ref['lot']) if ref else ('-',None)
        sel_party=get(q,'party')
        sel_kind=get(q,'party_kind')
        if sel_party and sel_kind in ('purchase','sale'):
            if edit_id:
                r=select_record(c,'payments',edit_id)
                body+=panel(f'Edit payment #{r["id"]}',form('edit_payment',csrf,hidden('id',r['id'])+dt(r['day'])+field('amount','Payment (₹)','number',rupees_str(r['amount']))+field('note','Payment method / reference','text',r['note'])+f'<a class="btn secondary" href="/ledger?{urlencode({"party_kind":sel_kind,"party":sel_party})}">Cancel</a>','Save changes'))
            src_recs=[r for r in (p_info.values() if sel_kind=='purchase' else s_info.values()) if (r['supplier'] if sel_kind=='purchase' else r['customer']).strip().lower()==sel_party.lower() and (sel_kind=='purchase' or not r['voided'])]
            src_ids={r['id'] for r in src_recs}
            party_pays=[r for r in rows(c,'SELECT * FROM payments WHERE kind=? ORDER BY day ASC, id ASC',(sel_kind,)) if r['ref'] in src_ids]
            tot_bill=sum(r['total'] for r in src_recs)
            tot_pd=sum(r['amount'] for r in party_pays)
            rem_bal=tot_bill-tot_pd
            body+=f'<div class="actions"><a class="btn secondary" href="/ledger">← Back to Payments & Ledgers</a></div>'
            body+=f'<div class="metrics">{metric(("Supplier" if sel_kind=="purchase" else "Customer"),sel_party)}{metric("Total Amount",money(tot_bill))}{metric("Total Paid",money(tot_pd))}{metric("Remaining Balance",money(rem_bal))}{metric("Payments Count",str(len(party_pays)))}</div>'
            p_rows=[]
            for idx,r in enumerate(party_pays,1):
                _,lot_i=pay_party(r)
                ref_lbl=(purchase_no(r['ref']) if r['kind']=='purchase' else inv(r['ref']))+(f' · {lotno(lot_i)}' if lot_i else '')
                rw=[f'<b>Payment {idx}</b>',fmt_dt(r),ref_lbl,money(r['amount']),esc(r['note']),esc(r['actor'])]
                if is_admin: rw.append(edit_btn('ledger',r['id']))
                p_rows.append(rw)
            hdrs=['Payment #','Date & Time','Reference','Amount','Note','Recorded by']
            if is_admin: hdrs.append('Actions')
            f_rw=['Total ('+str(len(party_pays))+')','','',money(tot_pd),'','']
            if is_admin: f_rw.append('')
            body+=panel(f'{sel_party} — Complete Payment Details',table(hdrs,p_rows,f_rw))
        else:
            if edit_id:
                r=select_record(c,'payments',edit_id)
                body+=panel(f'Edit payment #{r["id"]}',form('edit_payment',csrf,hidden('id',r['id'])+dt(r['day'])+field('amount','Payment (₹)','number',rupees_str(r['amount']))+field('note','Payment method / reference','text',r['note'])+'<a class="btn secondary" href="/ledger">Cancel</a>','Save changes'))
            for k,title,prm in [('purchase','Supplier payments / देनदारी','p2'),('sale','Customer receipts / लेनदारी','p3')]:
                rs,pm,t=ledger(c,k,fp,prm); opts=[(r['id'],(purchase_no(r['id']) if k=='purchase' else inv(r['id']))+' · '+r['supplier' if k=='purchase' else 'customer']+' · Due '+money(r['total']-pm.get(r['id'],0)),'') for r in rs if r['total']>pm.get(r['id'],0)]
                body+=panel(title,t+form('payment',csrf,hidden('kind',k)+dt()+sel('ref','Outstanding transaction',opts)+field('amount','Payment (₹)','number')+field('note','Payment method / reference'),'Record payment'))
            raw_pays=rows(c,'SELECT * FROM payments ORDER BY amount DESC, id DESC')
            enriched=[]
            for r in raw_pays:
                pname,lot_i=pay_party(r)
                enriched.append({'r':r,'party':pname,'lot':lot_i,'dt':fmt_dt(r),'hay':f'{r["kind"]} {pname} {r["note"]} {r["actor"]} {(purchase_no(r["ref"]) if r["kind"]=="purchase" else inv(r["ref"]))}'.lower()})
            fl_from=fp['f_from']; fl_to=fp['f_to']; fl_pa=fp['f_party'].lower()
            flt_pays=[e for e in enriched if (not fl_from or e['r']['day']>=fl_from) and (not fl_to or e['r']['day']<=fl_to) and (not fl_pa or fl_pa in e['hay'])]
            tot_pay=sum(e['r']['amount'] for e in flt_pays)
            page_pay,p,pages,total=paginate(flt_pays,fp['p'])
            p_headers=['Date & Time','Customer / Supplier','Type','Reference','Amount','Note','Recorded by']
            if is_admin: p_headers.append('Actions')
            p_data=[]
            for e in page_pay:
                r=e['r']; pname=e['party']; lot_i=e['lot']
                p_link=f'<a style="font-weight:700;color:#1b6b3e;text-decoration:underline" href="/ledger?{urlencode({"party_kind":r["kind"],"party":pname})}">{esc(pname)}</a>' if pname!='-' else '-'
                ref_lbl=(purchase_no(r['ref']) if r['kind']=='purchase' else inv(r['ref']))+(f' · {lotno(lot_i)}' if lot_i else '')
                row=[e['dt'],p_link,r['kind'],ref_lbl,money(r['amount']),esc(r['note']),esc(r['actor'])]
                if is_admin: row.append(edit_btn('ledger',r['id']))
                p_data.append(row)
            pf_row=['Total ('+str(total)+')','','','',money(tot_pay),'','']
            if is_admin: pf_row.append('')
            body+=panel('Payment history',filter_bar(c,'ledger',fp,show_lot=False,party_label='Customer / Supplier / Note')+totals_bar([('Payments',total),('Total Amount',money(tot_pay))])+table(p_headers,p_data,pf_row)+pager_html('ledger',fp,p,pages,total))
    elif page=='staff':
        person_id=int(get(q,'person')) if get(q,'person').isdigit() else None
        all_acc=rows(c,'SELECT * FROM staff_accounts ORDER BY name')
        all_st=rows(c,'SELECT * FROM staff_ledger ORDER BY day ASC, id ASC')
        if person_id:
            acc=select_record(c,'staff_accounts',person_id)
            p_entries=[r for r in all_st if r['staff_name'].strip().lower()==acc['name'].strip().lower()]
            run_bal=0; with_bal=[]
            for r in p_entries:
                run_bal += r['amount'] if r['kind']=='paid' else -r['amount']
                with_bal.append((r,run_bal))
            with_bal.reverse()
            tot_rec=sum(r['amount'] for r in p_entries if r['kind']=='received')
            tot_paid=sum(r['amount'] for r in p_entries if r['kind']=='paid')
            net_bal=tot_paid-tot_rec
            inits=''.join(w[0] for w in acc['name'].split()[:2]).upper() or '?'
            info_parts=[x for x in (esc(acc['phone']),esc(acc['email']),esc(acc['address'])) if x]
            digits=re.sub(r'\D','',acc['phone'])
            wa_num=('91'+digits) if len(digits)==10 else digits
            wa_msg=urlencode({'text':f"Hello {acc['name']}, your Groundnut ERP Khata pending balance is {money_pdf(abs(net_bal))}. Thank you."})
            wa_btn=f'<a class="btn" style="background:#25a244" target="_blank" href="https://wa.me/{wa_num}?{wa_msg}">WhatsApp Reminder</a>' if digits else ''
            sms_btn=f'<a class="btn secondary" href="sms:{esc(acc["phone"])}?body={wa_msg[5:]}">SMS Reminder</a>' if digits else ''
            csv_btn=f'<a class="btn secondary" href="/export?name=staff_person&person={acc["id"]}">Download CSV</a>'
            edit_acc_btn=f'<a class="btn secondary" href="/staff?person={acc["id"]}&edit_acc=1">Edit Details</a>' if is_admin else ''
            body+=f'<div class="actions"><a class="btn secondary" href="/staff">← All Staff</a>{wa_btn}{sms_btn}{csv_btn}{edit_acc_btn}</div>'
            body+=f'<div class="khead"><div class="kleft"><div class="kava">{esc(inits)}</div><div class="kmeta"><b>{esc(acc["name"])}</b><small>{" · ".join(info_parts) or "No contact info"}</small></div></div></div>'
            bal_lbl='Aapko milenge' if net_bal>0 else ('Aap denge' if net_bal<0 else 'Settled')
            body+=f'<div class="kbal"><div><small class="muted">{bal_lbl}</small><br><strong style="color:{"#c93327" if net_bal>0 else ("#1b6b3e" if net_bal<0 else "#1a65d6")}">{money(abs(net_bal))}</strong></div><div class="inline"><span class="st-red">Aapne diye: {money(tot_paid)}</span><span class="st-green">Aapko mile: {money(tot_rec)}</span></div></div>'
            if is_admin and get(q,'edit_acc')=='1':
                body+=panel('Edit staff details',form('edit_staff_account',csrf,hidden('id',acc['id'])+hidden('return_person',acc['id'])+field('staff_name','Staff name','text',acc['name'])+phone_field(acc['phone'],'Staff phone')+field('email','Email (optional)','email',acc['email'],req=False)+field('address','Address (optional)','text',acc['address'],req=False)+f'<a class="btn secondary" href="/staff?person={acc["id"]}">Cancel</a>','Save details'))
            if edit_id:
                er=select_record(c,'staff_ledger',edit_id)
                body+=panel(f'Edit entry #{er["id"]}',form('edit_staff_entry',csrf,hidden('id',er['id'])+hidden('return_person',acc['id'])+dt(er['day'])+hidden('staff_name',acc['name'])+hidden('phone',acc['phone'])+hidden('email',acc['email'])+sel('kind','Type',[('received','Received',''),('paid','Send / Paid','')],er['kind'])+field('amount','Amount (₹)','number',rupees_str(er['amount']))+field('note','Note / Reason','text',er['note'],req=False)+f'<a class="btn secondary" href="/staff?person={acc["id"]}">Cancel</a>','Save changes'))
            st_in=hidden('return_person',acc['id'])+hidden('staff_name',acc['name'])+hidden('phone',acc['phone'])+hidden('email',acc['email'])+dt()+field('amount','Amount (₹)','number','')+field('note','Note / Reason','text','',req=False,extra='placeholder="e.g. Salary, Advance, Online"')
            btn_pair='<button type="submit" name="kind" value="paid" class="kred">AAPNE DIYE ₹</button><button type="submit" name="kind" value="received" class="kgrn">AAPKO MILE ₹</button>'
            body+=panel('Add entry for '+acc['name'],f'<form method="post" action="/action" autocomplete="off" class="grid">{hidden("csrf",csrf)}{hidden("submit_token",secrets.token_urlsafe(16))}{hidden("op","staff_entry")}{st_in}<div class="inline">{btn_pair}</div></form>')
            flt_wb=[(r,rb) for r,rb in with_bal if (not fp['f_from'] or r['day']>=fp['f_from']) and (not fp['f_to'] or r['day']<=fp['f_to']) and (not fp['f_product'] or r['kind']==fp['f_product']) and (not fp['f_party'] or fp['f_party'].lower() in (r['note'] or '').lower())]
            page_wb,ep,epages,etotal=paginate(flt_wb,fp['p'])
            f_bar=(f'<form method="get" action="/staff" class="filterbar">{hidden("person",acc["id"])}'
                   f'<label>From date<input type="date" name="f_from" value="{esc(fp["f_from"])}"></label>'
                   f'<label>To date<input type="date" name="f_to" value="{esc(fp["f_to"])}"></label>'
                   f'<label>Note search<input type="search" name="f_party" value="{esc(fp["f_party"])}" placeholder="Search note..."></label>'
                   f'<label>Type<select name="f_product"><option value="">All</option><option value="paid"{" selected" if fp["f_product"]=="paid" else ""}>Aapne Diye</option><option value="received"{" selected" if fp["f_product"]=="received" else ""}>Aapko Mile</option></select></label>'
                   f'<div class="inline"><button type="submit">Filter</button><a class="btn secondary" href="/staff?person={acc["id"]}">Reset</a></div></form>')
            rows_html=''
            if page_wb:
                rows_html='<div class="kentry" style="background:#edf3eb;font-size:12px;font-weight:750;color:#496452"><div>ENTRIES</div><div style="text-align:right">AAPNE DIYE</div><div style="text-align:right">AAPKO MILE</div><div></div></div>'
                for r,rb in page_wb:
                    diy_h='<span class="st-red">'+money(r['amount'])+'</span>' if r['kind']=='paid' else ''
                    mil_h='<span class="st-green">'+money(r['amount'])+'</span>' if r['kind']=='received' else ''
                    ed=f'<a class="btn secondary" style="padding:5px 10px;font-size:12px" href="/staff?person={acc["id"]}&edit={r["id"]}">Edit</a>' if is_admin else ''
                    rows_html+=f'<div class="kentry"><div><b>{esc(r["note"] or ("Aapne Diye" if r["kind"]=="paid" else "Aapko Mile"))}</b><br><small>{esc(r["day"])}</small><br><span class="kchip">Bal. {money(abs(rb))}</span></div><div style="text-align:right">{diy_h}</div><div style="text-align:right">{mil_h}</div><div class="kact">{ed}</div></div>'
            else:
                rows_html='<p class="muted">No entries yet for '+esc(acc['name'])+'.</p>'
            p_fp={**fp,'person':str(acc['id'])}
            body+=panel(f'{acc["name"]} — Transaction history',f_bar+rows_html+pager_html('staff',p_fp,ep,epages,etotal,'p'))
        else:
            range_mode=get(q,'range')
            today_d=today_date()
            from_d=fp['f_from']; to_d=fp['f_to']
            if range_mode=='daily': from_d=to_d=today_d.isoformat()
            elif range_mode=='weekly':
                from datetime import timedelta
                from_d=(today_d-timedelta(days=6)).isoformat(); to_d=today_d.isoformat()
            elif range_mode=='monthly':
                from_d=today_d.replace(day=1).isoformat(); to_d=today_d.isoformat()
            st_in_range=[r for r in all_st if (not from_d or r['day']>=from_d) and (not to_d or r['day']<=to_d)]
            agg={}
            for r in st_in_range:
                k=r['staff_name'].strip().lower()
                a_st=agg.setdefault(k,[0,0,r['day']])
                if r['kind']=='received': a_st[0]+=r['amount']
                else: a_st[1]+=r['amount']
                if r['day']>a_st[2]: a_st[2]=r['day']
            tot_rec=sum(v[0] for v in agg.values())
            tot_paid=sum(v[1] for v in agg.values())
            net_bal=tot_rec-tot_paid
            tot_get=0; tot_give=0
            cards=[]
            for acc in all_acc:
                k=acc['name'].strip().lower()
                rec_v,paid_v,last_d=agg.get(k,[0,0,''])
                bal=paid_v-rec_v
                if bal>0: tot_get+=bal
                elif bal<0: tot_give+=(-bal)
                if fp['f_party']:
                    hay=f'{acc["name"]} {acc["phone"]} {acc["email"]} {acc["address"]}'.lower()
                    if fp['f_party'].lower() not in hay: continue
                cards.append((acc,rec_v,paid_v,bal,last_d))
            cards.sort(key=lambda x:(abs(x[3])==0,-abs(x[3]),-(x[1]+x[2]),x[0]['name'].lower()))
            body+=(f'<div class="kbhero"><div class="kbcard"><div class="kbcols">'
                   f'<div class="kbcol"><small>Aap denge</small><strong style="color:#1b6b3e">{esc(money(tot_give))}</strong></div>'
                   f'<div class="kbcol"><small>Aapko milenge</small><strong style="color:#c93327">{esc(money(tot_get))}</strong></div>'
                   f'</div><div class="kbfoot">'
                   f'<a href="/export?name=staff">📄 REPORT DEKHEIN (CSV)</a>'
                   f'<button type="button" onclick="document.querySelector(\'#kb_add_panel\').classList.toggle(\'open\')">+ ADD STAFF</button>'
                   f'</div></div><div style="height:16px"></div></div>')
            body+=f'<div id="kb_add_panel" class="kbadd{" open" if not all_acc else ""}">'+panel('Add new staff account / नया स्टाफ खाता',form('staff_account',csrf,field('staff_name','Staff name')+phone_field('','Staff phone')+field('email','Email (optional)','email','',req=False)+field('address','Address (optional)','text','',req=False),'Create Khata'))+'</div>'
            r_links=''.join(f'<a class="btn {"" if range_mode==rv else "secondary"}" href="/staff{("?range="+rv) if rv else ""}">{rl}</a>' for rv,rl in [('','All Time'),('daily','Daily'),('weekly','Weekly'),('monthly','Monthly')])
            s_bar=(f'<div class="actions">{r_links}</div>'
                   f'<form method="get" action="/staff" class="filterbar">'
                   f'<label>Search staff<input type="search" name="f_party" value="{esc(fp["f_party"])}" placeholder="Staff search karein..."></label>'
                   f'<label>From date<input type="date" name="f_from" value="{esc(fp["f_from"])}"></label>'
                   f'<label>To date<input type="date" name="f_to" value="{esc(fp["f_to"])}"></label>'
                   f'<div class="inline"><button type="submit">Filter</button><a class="btn secondary" href="/staff">Reset</a></div></form>')
            page_cards,sp,spages,stotal=paginate(cards,fp['p'])
            list_html=''
            if page_cards:
                av_cols=['#1a65d6','#0f8b8d','#2e7d32','#6a4c93','#183b30','#c05621']
                rows_c=[]
                for idx,(acc,rv,pv,bal,ld) in enumerate(page_cards):
                    inits=''.join(w[0] for w in acc['name'].split()[:2]).upper() or '?'
                    col='#c93327' if bal>0 else ('#1b6b3e' if bal<0 else '#1a65d6')
                    lbl='Aapko milenge' if bal>0 else ('Aap denge' if bal<0 else 'Settled')
                    av_bg=av_cols[idx%len(av_cols)]
                    sub_info=' · '.join(x for x in (esc(acc['phone']),ld if ld else 'No entries yet') if x)
                    rows_c.append(f'<a class="krow" href="/staff?person={acc["id"]}"><div class="kleft"><div class="kava" style="background:{av_bg}">{esc(inits)}</div><div class="kmeta"><b>{esc(acc["name"])}</b><small>{sub_info}</small></div></div><div class="kright"><div class="kamt" style="color:{col}">{money(abs(bal))}</div><div class="ksub">{lbl}</div></div></a>')
                list_html=f'<div class="klist">{"".join(rows_c)}</div>'
            else:
                list_html='<p class="muted">No staff accounts yet. Click + ADD STAFF above to create one.</p>'
            body+=panel(f'Staff Khata ({stotal})',s_bar+list_html+pager_html('staff',fp,sp,spages,stotal,'p'))
    elif page=='reports':
        rr=[r for r in report_rows(c) if not fp['f_lot'] or str(r[0])==fp['f_lot']]
        rr.sort(key=lambda r:(r[4]==0,-r[4],-r[1],r[0]))
        tot_c=sum(r[1] for r in rr); tot_e=sum(r[2] for r in rr); tot_r=sum(r[3] for r in rr); tot_rem=sum(r[4] for r in rr); tot_d=sum(r[5] for r in rr)
        body='<div class="note">Final lot profit is shown only after all raw, production and finished goods are cleared. Open lots show sales less total recorded lot costs (not final profit). Shells, soil, moisture and wastage are treated as non-saleable.</div>'
        rf_row=['Total ('+str(len(rr))+')',money(tot_c),money(tot_e),money(tot_r),qty(tot_rem),money(tot_d),'']
        page_rr,rp,rpages,rtotal=paginate(rr,fp['p'])
        body+=panel('Lot-wise profit & loss',filter_bar(c,'reports',fp,show_dates=False,lots=ls)+table(['Lot','Purchase cost','Processing','Sales','Remaining / in process','Sales less costs','Final P/L'],[[lotno(l),money(cost),money(exp),money(rev),qty(rem),money(diff),money(diff) if rem==0 else 'Open lot'] for l,cost,exp,rev,rem,diff in page_rr],rf_row)+pager_html('reports',fp,rp,rpages,rtotal))
        cli_lots={}
        cli_staff=set()
        for r in rows(c,'SELECT DISTINCT supplier,lot FROM purchases'):
            if r[0] and r[0].strip(): cli_lots.setdefault(r[0].strip(),set()).add(r[1])
        for r in rows(c,'SELECT DISTINCT customer,lot FROM sales'):
            if r[0] and r[0].strip(): cli_lots.setdefault(r[0].strip(),set()).add(r[1])
        for r in rows(c,'SELECT DISTINCT customer,lot FROM quotes'):
            if r[0] and r[0].strip(): cli_lots.setdefault(r[0].strip(),set()).add(r[1])
        for r in rows(c,'SELECT DISTINCT staff_name FROM staff_ledger'):
            if r[0] and r[0].strip(): cli_staff.add(r[0].strip())
        all_clients=sorted(set(cli_lots.keys())|cli_staff,key=str.lower)
        c_items=['<div class="lotopt avail sel" data-val="" data-label="all clients" data-text="All clients"><span>All clients</span><small>Everyone</small></div>']
        for nm in all_clients:
            lots_sorted=sorted(cli_lots.get(nm,set()))
            lot_txt=', '.join(lotno(l) for l in lots_sorted) if lots_sorted else 'Staff'
            disp=f'{nm} - {lot_txt}'
            c_items.append(f'<div class="lotopt avail" data-val="{esc(nm)}" data-label="{esc(disp.lower())}" data-text="{esc(disp)}"><span>{esc(disp)}</span></div>')
        cli_picker=(f'<label>Select client / party (searchable)<div class="lotpicker" data-clientpicker>'
                    f'<input type="hidden" id="exp_client" value="">'
                    f'<button type="button" class="lotbtn"><span>All clients</span><small>▼</small></button>'
                    f'<div class="lotmenu"><input type="search" class="lotsearch" placeholder="Search client / supplier / staff...">'
                    f'<div class="lotlist">{"".join(c_items)}</div></div></div></label>')
        lot_sel='<label>Select lot for CSV download<select id="exp_lot"><option value="">All lots</option>'+''.join(f'<option value="{l}">{lotno(l)}</option>' for l in ls)+'</select></label>'
        complete_btn='<a id="exp_lot_complete" class="btn" style="display:none" href="#">Download Complete Data (CSV)</a>'
        cli_complete_btn='<a id="exp_client_complete" class="btn" style="display:none" href="#">Download Client Complete Data (CSV)</a>'
        csv_btns=''.join(f'<a class="btn secondary exp-csv" data-base="/export?name={n}" href="/export?name={n}">{esc(n.title())} CSV</a>' for n in ('purchases','transfers','production','sales','quotes','payments','lots','stock','profit','staff'))
        body+=panel('Export registers',f'<div class="expgrid">{lot_sel}{cli_picker}</div><div class="actions">'+complete_btn+cli_complete_btn+'<a class="btn" href="/export?name=dashboard_pdf">Dashboard PDF</a>'+csv_btns+'</div><small>Select a lot or client to filter CSVs and show the single-file Complete Data download button. All CSVs use readable units (QTL / KG and Rupees ₹).</small>')
    elif page=='admin':
        if not is_admin: return panel('Access denied','Only admin can manage users.')
        users=rows(c,'SELECT name,role FROM users ORDER BY name')
        u_opts=[(u['name'],f"{u['name']} ({u['role']})",'') for u in users]
        page_u,up,upages,utotal=paginate(users,fp['p2'])
        aud=rows(c,'SELECT * FROM audit ORDER BY id DESC LIMIT 200')
        page_aud,p,pages,total=paginate(aud,fp['p'])
        body=panel('Change password',form('change_password',csrf,sel('name','Select user',u_opts,'admin')+field('password','New password (10+ characters)','password')+field('confirm_password','Confirm new password','password'),'Update password'))+panel('Create staff account',form('user',csrf,field('name','Username')+field('password','Password (10+ characters)','password'),'Create staff'))+panel('Users',table(['Username','Role'],[[esc(r['name']),esc(r['role'])] for r in page_u])+pager_html('admin',fp,up,upages,utotal,'p2'))+panel('Audit history',table(['Time (UTC)','User','Action','Details'],[[r['stamp'],esc(r['actor']),esc(r['action']),esc(r['detail'])] for r in page_aud])+pager_html('admin',fp,p,pages,total))
    return body

def layout(page,body,user=None,csrf='',msg='',error=False):
    notice=(f'<div class="toast{" err" if error else ""}" role="status"><div class="tic">{"!" if error else "✓"}</div><div class="tbody"><strong>{"Action Failed" if error else "Success"}</strong><span>{esc(msg)}</span></div><button type="button" aria-label="Close">×</button><div class="tbar"></div></div>') if msg else ''
    if user:
        nav=''.join(f'<a class="{"active" if p==page else ""}" href="/{p}">{esc(n)}</a>' for p,n in NAV.items() if p!='admin' or user['role']=='admin')
        db_lbl='PostgreSQL' if DATABASE_URL else 'SQLite'
        user_badge=(f'<span class="muted">{esc(user["name"])} · {esc(user["role"])}</span>') if page=='admin' else ''
        content='<aside><div class="brandbar"><div class="brand">Groundnut ERP<small>Processing & inventory</small></div><button type="button" class="menutoggle">☰ Menu</button></div><nav>'+nav+'</nav><form method="post" action="/logout" class="logout">'+hidden('csrf',csrf)+'<button>Sign out</button></form></aside><main><header><h1>'+esc(NAV.get(page,page))+'</h1>'+user_badge+'</header>'+notice+body+'<div class="footer">Groundnut ERP · '+db_lbl+' database · 1 QTL = 100 KG</div></main>'
        body_cls=''
    else:
        content='<div class="login"><main>'+notice+body+'</main></div>'
        body_cls=' class="login-bg"'
    return '<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Groundnut ERP</title><style>'+CSS+'</style><script>'+JS+'</script></head><body'+body_cls+'>'+content+'</body></html>'

def invoice(c,i):
    r=select_record(c,'sales',i)
    contact=f'<br>Phone: {esc(r["phone"])}' if r['phone'] else ''
    if r['email']: contact+=f'<br>Email: {esc(r["email"])}'
    return panel(inv(i),'<p><b>Sales invoice / बिक्री बिल</b></p><p>Date: '+r['day']+'<br>Customer: '+esc(r['customer'])+contact+'<br>Lot: '+lotno(r['lot'])+'</p>'+table(['Product','Weight','Rate','Amount'],[[PRODUCTS[r['product']],qty(r['grams']),money(r['rate'])+'/kg',money(r['total'])]])+'<p>Received: '+money(paid(c,'sale',i))+'</p><p><b>Balance: '+money(r['total']-paid(c,'sale',i))+'</b></p>'+('<p class="warning">CANCELLED: '+esc(r['reason'])+'</p>' if r['voided'] else '')+'<button onclick="window.print()">Print invoice</button><p><small>Internal commercial record; no GST/tax calculation.</small></p>')

def quote_view(c,i):
    r=select_record(c,'quotes',i)
    contact=f'<br>Phone: {esc(r["phone"])}' if r['phone'] else ''
    if r['email']: contact+=f'<br>Email: {esc(r["email"])}'
    mailto=f'mailto:{esc(r["email"])}?subject={urlencode({"":f"Quote {quote_no(i)}"})[1:]}' if r['email'] else ''
    extra=f' <a class="btn secondary" href="{mailto}">Open in Email App</a>' if mailto else ''
    return panel(quote_no(i),'<p><b>Quotation / कोटेशन</b></p><p>Date: '+r['day']+'<br>Customer: '+esc(r['customer'])+contact+'<br>Lot: '+lotno(r['lot'])+'<br>Status: '+esc(r['status'])+'</p>'+table(['Product','Weight','Rate','Total'],[[PRODUCTS[r['product']],qty(r['grams']),money(r['rate'])+'/kg',money(r['total'])]])+(f'<p>Notes: {esc(r["notes"])}</p>' if r['notes'] else '')+'<div class="actions"><button onclick="window.print()">Print quote</button>'+extra+'<a class="btn secondary" href="/quotes">Back to quotes</a></div>')

def pdf_escape(s):
    return s.encode('latin-1','replace').decode('latin-1').replace('\\','\\\\').replace('(','\\(').replace(')','\\)')

def build_dashboard_pdf(c,user):
    ls=all_lots(c)
    pur=sum(r['total'] for r in purchase_rows(c)); pay=sum(paid(c,'purchase',r['id']) for r in purchase_rows(c))
    sr=[r for r in sales_rows(c) if not r['voided']]; rev=sum(r['total'] for r in sr); rec=sum(paid(c,'sale',r['id']) for r in sr)
    lines=[
        ('B','Groundnut ERP - Dashboard Business Summary',15),
        ('N',f'Generated: {now_stamp()}   |   User: {user["name"]} ({user["role"]})',9),
        ('N','',6),
        ('B','KEY METRICS',11),
        ('N',f'Raw stock: {qty(sum(raw(c,l) for l in ls))}   |   In production: {qty(sum(wip(c,l)+pending(c,l) for l in ls))}',10),
        ('N',f'Shingdana ready: {qty(sum(available(c,l,"shingdana") for l in ls))}   |   Fada ready: {qty(sum(available(c,l,"fada") for l in ls))}',10),
        ('N',f'Small peanuts ready: {qty(sum(available(c,l,"kacchi_mungfali") for l in ls))}',10),
        ('N',f'Total purchases: {money_pdf(pur)}   |   Total sales: {money_pdf(rev)}',10),
        ('N',f'Supplier payable: {money_pdf(pur-pay)}   |   Customer receivable: {money_pdf(rev-rec)}',10),
        ('N','',6),
        ('B','FINISHED GOODS BY LOT',11),
    ]
    fg_rows=[[lotno(l),p,qty(produced(c,l,p)),qty(sold(c,l,p)),qty(available(c,l,p))] for l in ls for p in PROD_COLS if produced(c,l,p) or sold(c,l,p)]
    if fg_rows:
        for row in fg_rows:
            lines.append(('N',f'{row[0]} | {row[1]:<16} | Recv: {row[2]:<12} | Sold: {row[3]:<12} | Avail: {row[4]}',9))
    else:
        lines.append(('N','No finished goods records yet.',9))
    lines.extend([('N','',6),('B','LOT-WISE PROFIT & LOSS',11)])
    rr=report_rows(c)
    if rr:
        for l,cost,exp,l_rev,rem,diff in rr:
            pl=money_pdf(diff) if rem==0 else 'Open lot'
            lines.append(('N',f'{lotno(l)} | Cost: {money_pdf(cost)} | Proc: {money_pdf(exp)} | Sales: {money_pdf(l_rev)} | Rem: {qty(rem)} | P/L: {pl}',9))
    else:
        lines.append(('N','No lots recorded yet.',9))

    pages=[]; cur=[]; y=760
    for font,text,size in lines:
        step=size+5
        if y-step<45:
            pages.append(cur); cur=[]; y=760
        if text:
            fref='/F2' if font=='B' else '/F1'
            cur.append(f'BT {fref} {size} Tf 42 {y} Td ({pdf_escape(text)}) Tj ET')
        y-=step
    if cur or not pages: pages.append(cur)

    objs=[]
    def add_obj(body):
        objs.append(body); return len(objs)
    f1=add_obj('<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>')
    f2=add_obj('<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold >>')
    pages_id=len(objs)+1
    page_ids=[]
    objs.append('')
    for p in pages:
        stream='\n'.join(p)
        cid=add_obj(f'<< /Length {len(stream.encode("latin-1","replace"))} >>\nstream\n{stream}\nendstream')
        pid=add_obj(f'<< /Type /Page /Parent {pages_id} 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 {f1} 0 R /F2 {f2} 0 R >> >> /Contents {cid} 0 R >>')
        page_ids.append(pid)
    kids=' '.join(f'{pid} 0 R' for pid in page_ids)
    objs[pages_id-1]=f'<< /Type /Pages /Kids [{kids}] /Count {len(page_ids)} >>'
    cat=add_obj(f'<< /Type /Catalog /Pages {pages_id} 0 R >>')

    out=io.BytesIO()
    out.write(b'%PDF-1.4\n')
    offsets=[]
    for idx,obj in enumerate(objs,1):
        offsets.append(out.tell())
        out.write(f'{idx} 0 obj\n{obj}\nendobj\n'.encode('latin-1','replace'))
    xref_pos=out.tell()
    out.write(f'xref\n0 {len(objs)+1}\n0000000000 65535 f \n'.encode('ascii'))
    for off in offsets:
        out.write(f'{off:010d} 00000 n \n'.encode('ascii'))
    out.write(f'trailer\n<< /Size {len(objs)+1} /Root {cat} 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n'.encode('ascii'))
    return out.getvalue()

def export(c,name,user,lot_filter=None,client_filter=''):
    if name=='dashboard_pdf':
        return build_dashboard_pdf(c,user),'application/pdf',f'groundnut-erp-dashboard-{today_iso()}.pdf'
    def qtl_n(v): return float(Decimal(v)/100000)
    def kg_n(v): return float(Decimal(v)/1000)
    def rs_n(v): return float(Decimal(v)/100)
    lf=int(lot_filter) if lot_filter and str(lot_filter).isdigit() else None
    cf=(client_filter or '').strip()
    cfl=cf.lower()
    slug=re.sub(r'[^a-zA-Z0-9_-]+','-',cf).strip('-')[:40] if cf else ''
    suffix=(f'-{lotno(lf)}' if lf else '')+(f'-{slug}' if slug else '')
    if name=='purchases':
        heads=['purchase_no','lot','date','supplier','material','dana_pct','weight_qtl','weight_kg','unit','rate_rupees','material_cost_rupees','transport_rupees','total_rupees','actor']
        rs=rows(c,'SELECT * FROM purchases WHERE lot=? ORDER BY id',(lf,)) if lf else rows(c,'SELECT * FROM purchases ORDER BY id')
        if cfl: rs=[r for r in rs if r['supplier'].strip().lower()==cfl]
        rs.sort(key=lambda r:(r['total']==0,-r['total'],-r['grams'],-r['id']))
        data=[[purchase_no(r['id']),lotno(r['lot']),r['day'],r['supplier'],r['material'],(r['dana_pct']+'%') if r['dana_pct'] else '',qtl_n(r['grams']),kg_n(r['grams']),r['unit'],rs_n(r['rate']),rs_n(r['base']),rs_n(r['transport']),rs_n(r['total']),r['actor']] for r in rs]
    elif name=='transfers':
        heads=['batch_no','lot','date','weight_qtl','weight_kg','machine','actor']
        rs=rows(c,'SELECT * FROM transfers WHERE lot=? ORDER BY id',(lf,)) if lf else rows(c,'SELECT * FROM transfers ORDER BY id')
        rs.sort(key=lambda r:(r['grams']==0,-r['grams'],-r['id']))
        data=[[batch(r['id']),lotno(r['lot']),r['day'],qtl_n(r['grams']),kg_n(r['grams']),r['machine'],r['actor']] for r in rs]
    elif name=='production':
        heads=['batch_no','lot','date','shingdana_qtl','fada_qtl','small_peanuts_qtl','shells_qtl','soil_qtl','moisture_qtl','waste_qtl','expense_rupees','stocked_date','actor']
        rs=rows(c,'SELECT p.*,t.lot FROM production p JOIN transfers t ON t.id=p.transfer WHERE t.lot=? ORDER BY p.id',(lf,)) if lf else rows(c,'SELECT p.*,t.lot FROM production p JOIN transfers t ON t.id=p.transfer ORDER BY p.id')
        rs.sort(key=lambda r:((r['shingdana']+r['fada']+r['kacchi_mungfali'])==0,-(r['shingdana']+r['fada']+r['kacchi_mungfali']),-r['expense'],-r['id']))
        data=[[batch(r['transfer']),lotno(r['lot']),r['day'],qtl_n(r['shingdana']),qtl_n(r['fada']),qtl_n(r['kacchi_mungfali']),qtl_n(r['shells']),qtl_n(r['soil']),qtl_n(r['moisture']),qtl_n(r['waste']),rs_n(r['expense']),r['stocked'] or '',r['actor']] for r in rs]
    elif name=='sales':
        heads=['invoice_no','lot','date','customer','phone','email','product','weight_qtl','weight_kg','rate_rupees_per_kg','total_rupees','initial_paid_rupees','status','reason','actor']
        rs=rows(c,'SELECT * FROM sales WHERE lot=? ORDER BY id',(lf,)) if lf else rows(c,'SELECT * FROM sales ORDER BY id')
        if cfl: rs=[r for r in rs if r['customer'].strip().lower()==cfl]
        rs.sort(key=lambda r:(1 if r['voided'] else 0,r['total']==0,-r['total'],-r['grams'],-r['id']))
        data=[[inv(r['id']),lotno(r['lot']),r['day'],r['customer'],r['phone'],r['email'],PRODUCTS[r['product']],qtl_n(r['grams']),kg_n(r['grams']),rs_n(r['rate']),rs_n(r['total']),rs_n(r['initial_paid']),'Cancelled' if r['voided'] else 'Active',r['reason'] or '',r['actor']] for r in rs]
    elif name=='quotes':
        heads=['quote_no','lot','date','customer','phone','email','product','weight_qtl','weight_kg','rate_rupees_per_kg','total_rupees','status','sent_at','notes','actor']
        rs=rows(c,'SELECT * FROM quotes WHERE lot=? ORDER BY id',(lf,)) if lf else rows(c,'SELECT * FROM quotes ORDER BY id')
        if cfl: rs=[r for r in rs if r['customer'].strip().lower()==cfl]
        rs.sort(key=lambda r:(r['total']==0,-r['total'],-r['grams'],-r['id']))
        data=[[quote_no(r['id']),lotno(r['lot']),r['day'],r['customer'],r['phone'],r['email'],PRODUCTS[r['product']],qtl_n(r['grams']),kg_n(r['grams']),rs_n(r['rate']),rs_n(r['total']),r['status'],r['sent_at'] or '',r['notes'],r['actor']] for r in rs]
    elif name=='payments':
        heads=['payment_id','date','kind','reference','amount_rupees','note','actor']
        rs=rows(c,'SELECT * FROM payments ORDER BY id')
        if lf or cfl:
            ps=rows(c,'SELECT id,lot,supplier FROM purchases')
            ss=rows(c,'SELECT id,lot,customer FROM sales')
            p_ids={r['id'] for r in ps if (not lf or r['lot']==lf) and (not cfl or r['supplier'].strip().lower()==cfl)}
            s_ids={r['id'] for r in ss if (not lf or r['lot']==lf) and (not cfl or r['customer'].strip().lower()==cfl)}
            rs=[r for r in rs if (r['kind']=='purchase' and r['ref'] in p_ids) or (r['kind']=='sale' and r['ref'] in s_ids)]
        rs.sort(key=lambda r:(r['amount']==0,-r['amount'],-r['id']))
        data=[[r['id'],r['day'],r['kind'],purchase_no(r['ref']) if r['kind']=='purchase' else inv(r['ref']),rs_n(r['amount']),r['note'],r['actor']] for r in rs]
    elif name=='lots':
        heads=['lot_id','lot_no']
        rs=rows(c,'SELECT id FROM lots WHERE id=? ORDER BY id DESC',(lf,)) if lf else rows(c,'SELECT id FROM lots ORDER BY id DESC')
        data=[[r['id'],lotno(r['id'])] for r in rs]
    elif name=='stock':
        heads=['lot','raw_qtl','in_production_qtl','pending_stock_qtl','shingdana_qtl','fada_qtl','kacchi_mungfali_qtl']
        ls_sel=[l for l in all_lots(c) if not lf or l==lf]
        st_rows=[(l,raw(c,l),wip(c,l),pending(c,l),available(c,l,'shingdana'),available(c,l,'fada'),available(c,l,'kacchi_mungfali')) for l in ls_sel]
        st_rows.sort(key=lambda x:((x[1]+x[2]+x[3]+x[4]+x[5]+x[6])==0,-(x[4]+x[5]+x[6]),-x[1],x[0]))
        data=[[lotno(l),rw/100000,wp/100000,pd/100000,sh/100000,fa/100000,km/100000] for l,rw,wp,pd,sh,fa,km in st_rows]
    elif name=='profit':
        heads=['lot','purchase_rupees','processing_rupees','sales_rupees','remaining_qtl','sales_less_cost_rupees','final_profit_rupees']
        rr=[r for r in report_rows(c) if not lf or r[0]==lf]
        rr.sort(key=lambda r:(r[4]==0,-r[4],-r[1],r[0]))
        data=[[lotno(l),cost/100,exp/100,rev/100,rem/100000,diff/100,diff/100 if not rem else 'Open'] for l,cost,exp,rev,rem,diff in rr]
    elif name=='staff':
        heads=['entry_id','date','staff_name','phone','email','type','amount_rupees','note','actor']
        rs=rows(c,'SELECT * FROM staff_ledger ORDER BY amount DESC, day DESC, id DESC')
        if cfl: rs=[r for r in rs if r['staff_name'].strip().lower()==cfl]
        rs.sort(key=lambda r:(r['amount']==0,-r['amount'],-r['id']))
        data=[[r['id'],r['day'],r['staff_name'],r['phone'],r['email'],r['kind'],rs_n(r['amount']),r['note'],r['actor']] for r in rs]
        suffix=f'-{slug}' if slug else ''
    elif name=='staff_person':
        pid=int(lot_filter) if lot_filter and str(lot_filter).isdigit() else None
        if not pid: raise ValueError('Select a staff account.')
        acc=select_record(c,'staff_accounts',pid)
        heads=['entry_id','date','type','amount_rupees','running_balance_rupees','note']
        data=[]; rb=0
        for r in rows(c,'SELECT * FROM staff_ledger WHERE LOWER(staff_name)=LOWER(?) ORDER BY day ASC, id ASC',(acc['name'],)):
            rb += r['amount'] if r['kind']=='paid' else -r['amount']
            data.append([r['id'],r['day'],r['kind'],rs_n(r['amount']),rs_n(rb),r['note']])
        data.reverse()
        slug_p=re.sub(r'[^a-zA-Z0-9_-]+','-',acc['name']).strip('-')[:40] or 'staff'
        def safe_s(v): return "'"+v if isinstance(v,str) and v.lstrip().startswith(('=','+','-','@','\t','\r')) else v
        s=io.StringIO(); w=csv.writer(s); w.writerow(heads); w.writerows([safe_s(v) for v in r] for r in data)
        return s.getvalue().encode('utf-8-sig'),'text/csv; charset=utf-8',f'{slug_p}-khata.csv'
    elif name=='client_complete':
        if not cfl: raise ValueError('Select a client first.')
        def safe_c(v): return "'"+v if isinstance(v,str) and v.lstrip().startswith(('=','+','-','@','\t','\r')) else v
        s=io.StringIO(); w=csv.writer(s)
        ps=sorted([r for r in rows(c,'SELECT * FROM purchases ORDER BY id') if r['supplier'].strip().lower()==cfl],key=lambda r:(r['total']==0,-r['total'],-r['grams'],-r['id']))
        ss=sorted([r for r in rows(c,'SELECT * FROM sales ORDER BY id') if r['customer'].strip().lower()==cfl],key=lambda r:(1 if r['voided'] else 0,r['total']==0,-r['total'],-r['grams'],-r['id']))
        qs=sorted([r for r in rows(c,'SELECT * FROM quotes ORDER BY id') if r['customer'].strip().lower()==cfl],key=lambda r:(r['total']==0,-r['total'],-r['grams'],-r['id']))
        st=sorted([r for r in rows(c,'SELECT * FROM staff_ledger ORDER BY amount DESC, day DESC, id DESC') if r['staff_name'].strip().lower()==cfl],key=lambda r:(r['amount']==0,-r['amount'],-r['id']))
        p_ids={r['id'] for r in ps}; s_ids={r['id'] for r in ss}
        pays=sorted([r for r in rows(c,'SELECT * FROM payments ORDER BY id') if (r['kind']=='purchase' and r['ref'] in p_ids) or (r['kind']=='sale' and r['ref'] in s_ids)],key=lambda r:(r['amount']==0,-r['amount'],-r['id']))
        pur_tot=sum(r['total'] for r in ps); pur_paid=sum(r['amount'] for r in pays if r['kind']=='purchase')
        sal_tot=sum(r['total'] for r in ss if not r['voided']); sal_rec=sum(r['amount'] for r in pays if r['kind']=='sale')
        st_rec=sum(r['amount'] for r in st if r['kind']=='received'); st_paid=sum(r['amount'] for r in st if r['kind']=='paid')
        w.writerow([f'COMPLETE CLIENT REPORT - {cf}'])
        w.writerow(['total_purchased_rupees','paid_to_supplier_rupees','supplier_due_rupees','total_sales_rupees','received_from_customer_rupees','customer_due_rupees','staff_received_rupees','staff_paid_rupees'])
        w.writerow([rs_n(pur_tot),rs_n(pur_paid),rs_n(pur_tot-pur_paid),rs_n(sal_tot),rs_n(sal_rec),rs_n(sal_tot-sal_rec),rs_n(st_rec),rs_n(st_paid)])
        w.writerow([]); w.writerow(['PURCHASES'])
        w.writerow(['purchase_no','lot','date','material','dana_pct','weight_qtl','weight_kg','unit','rate_rupees','base_rupees','transport_rupees','total_rupees'])
        for r in ps:
            w.writerow([safe_c(x) for x in [purchase_no(r['id']),lotno(r['lot']),r['day'],r['material'],(r['dana_pct']+'%') if r['dana_pct'] else '',qtl_n(r['grams']),kg_n(r['grams']),r['unit'],rs_n(r['rate']),rs_n(r['base']),rs_n(r['transport']),rs_n(r['total'])]])
        w.writerow([]); w.writerow(['SALES'])
        w.writerow(['invoice_no','lot','date','phone','email','product','weight_qtl','weight_kg','rate_rupees_per_kg','total_rupees','status'])
        for r in ss:
            w.writerow([safe_c(x) for x in [inv(r['id']),lotno(r['lot']),r['day'],r['phone'],r['email'],PRODUCTS[r['product']],qtl_n(r['grams']),kg_n(r['grams']),rs_n(r['rate']),rs_n(r['total']),'Cancelled' if r['voided'] else 'Active']])
        w.writerow([]); w.writerow(['QUOTES'])
        w.writerow(['quote_no','lot','date','phone','email','product','weight_qtl','rate_rupees_per_kg','total_rupees','status'])
        for r in qs:
            w.writerow([safe_c(x) for x in [quote_no(r['id']),lotno(r['lot']),r['day'],r['phone'],r['email'],PRODUCTS[r['product']],qtl_n(r['grams']),rs_n(r['rate']),rs_n(r['total']),r['status']]])
        w.writerow([]); w.writerow(['PAYMENTS'])
        w.writerow(['payment_id','date','kind','reference','amount_rupees','note'])
        for r in pays:
            w.writerow([safe_c(x) for x in [r['id'],r['day'],r['kind'],purchase_no(r['ref']) if r['kind']=='purchase' else inv(r['ref']),rs_n(r['amount']),r['note']]])
        w.writerow([]); w.writerow(['STAFF LEDGER'])
        w.writerow(['entry_id','date','phone','email','type','amount_rupees','note'])
        for r in st:
            w.writerow([safe_c(x) for x in [r['id'],r['day'],r['phone'],r['email'],r['kind'],rs_n(r['amount']),r['note']]])
        return s.getvalue().encode('utf-8-sig'),'text/csv; charset=utf-8',f'{slug or "client"}-complete-data.csv'
    elif name=='lot_complete':
        if not lf: raise ValueError('Select a lot first.')
        select_record(c,'lots',lf)
        def safe_c(v): return "'"+v if isinstance(v,str) and v.lstrip().startswith(('=','+','-','@','\t','\r')) else v
        s=io.StringIO(); w=csv.writer(s)
        rr=[r for r in report_rows(c) if r[0]==lf]
        w.writerow([f'COMPLETE LOT REPORT - {lotno(lf)}'])
        if rr:
            l,cost,exp,rev,rem,diff=rr[0]
            w.writerow(['purchase_rupees','processing_rupees','sales_rupees','remaining_qtl','sales_less_cost_rupees','final_profit_rupees'])
            w.writerow([cost/100,exp/100,rev/100,rem/100000,diff/100,diff/100 if not rem else 'Open'])
        w.writerow([]); w.writerow(['PURCHASES'])
        w.writerow(['purchase_no','date','supplier','material','dana_pct','weight_qtl','weight_kg','unit','rate_rupees','base_rupees','transport_rupees','total_rupees'])
        for r in rows(c,'SELECT * FROM purchases WHERE lot=? ORDER BY total DESC, grams DESC, id DESC',(lf,)):
            w.writerow([safe_c(x) for x in [purchase_no(r['id']),r['day'],r['supplier'],r['material'],(r['dana_pct']+'%') if r['dana_pct'] else '',qtl_n(r['grams']),kg_n(r['grams']),r['unit'],rs_n(r['rate']),rs_n(r['base']),rs_n(r['transport']),rs_n(r['total'])]])
        w.writerow([]); w.writerow(['TRANSFERS'])
        w.writerow(['batch_no','date','weight_qtl','weight_kg','machine'])
        for r in rows(c,'SELECT * FROM transfers WHERE lot=? ORDER BY grams DESC, id DESC',(lf,)):
            w.writerow([safe_c(x) for x in [batch(r['id']),r['day'],qtl_n(r['grams']),kg_n(r['grams']),r['machine']]])
        w.writerow([]); w.writerow(['PRODUCTION'])
        w.writerow(['batch_no','date','shingdana_qtl','fada_qtl','small_peanuts_qtl','shells_qtl','soil_qtl','moisture_qtl','waste_qtl','expense_rupees','stocked_date'])
        for r in sorted(rows(c,'SELECT p.* FROM production p JOIN transfers t ON t.id=p.transfer WHERE t.lot=? ORDER BY p.id',(lf,)),key=lambda r:((r['shingdana']+r['fada']+r['kacchi_mungfali'])==0,-(r['shingdana']+r['fada']+r['kacchi_mungfali']),-r['expense'],-r['id'])):
            w.writerow([safe_c(x) for x in [batch(r['transfer']),r['day'],qtl_n(r['shingdana']),qtl_n(r['fada']),qtl_n(r['kacchi_mungfali']),qtl_n(r['shells']),qtl_n(r['soil']),qtl_n(r['moisture']),qtl_n(r['waste']),rs_n(r['expense']),r['stocked'] or '']])
        w.writerow([]); w.writerow(['SALES'])
        w.writerow(['invoice_no','date','customer','phone','email','product','weight_qtl','weight_kg','rate_rupees_per_kg','total_rupees','status'])
        for r in sorted(rows(c,'SELECT * FROM sales WHERE lot=? ORDER BY id',(lf,)),key=lambda r:(1 if r['voided'] else 0,r['total']==0,-r['total'],-r['grams'],-r['id'])):
            w.writerow([safe_c(x) for x in [inv(r['id']),r['day'],r['customer'],r['phone'],r['email'],PRODUCTS[r['product']],qtl_n(r['grams']),kg_n(r['grams']),rs_n(r['rate']),rs_n(r['total']),'Cancelled' if r['voided'] else 'Active']])
        w.writerow([]); w.writerow(['QUOTES'])
        w.writerow(['quote_no','date','customer','phone','email','product','weight_qtl','rate_rupees_per_kg','total_rupees','status'])
        for r in sorted(rows(c,'SELECT * FROM quotes WHERE lot=? ORDER BY id',(lf,)),key=lambda r:(r['total']==0,-r['total'],-r['grams'],-r['id'])):
            w.writerow([safe_c(x) for x in [quote_no(r['id']),r['day'],r['customer'],r['phone'],r['email'],PRODUCTS[r['product']],qtl_n(r['grams']),rs_n(r['rate']),rs_n(r['total']),r['status']]])
        w.writerow([]); w.writerow(['PAYMENTS'])
        w.writerow(['payment_id','date','kind','reference','amount_rupees','note'])
        p_ids={r['id'] for r in rows(c,'SELECT id FROM purchases WHERE lot=?',(lf,))}
        s_ids={r['id'] for r in rows(c,'SELECT id FROM sales WHERE lot=?',(lf,))}
        for r in rows(c,'SELECT * FROM payments ORDER BY amount DESC, id DESC'):
            if (r['kind']=='purchase' and r['ref'] in p_ids) or (r['kind']=='sale' and r['ref'] in s_ids):
                w.writerow([safe_c(x) for x in [r['id'],r['day'],r['kind'],purchase_no(r['ref']) if r['kind']=='purchase' else inv(r['ref']),rs_n(r['amount']),r['note']]])
        w.writerow([]); w.writerow(['FINISHED GOODS STOCK'])
        w.writerow(['raw_qtl','in_production_qtl','pending_stock_qtl','shingdana_qtl','fada_qtl','kacchi_mungfali_qtl'])
        w.writerow([raw(c,lf)/100000,wip(c,lf)/100000,pending(c,lf)/100000,available(c,lf,'shingdana')/100000,available(c,lf,'fada')/100000,available(c,lf,'kacchi_mungfali')/100000])
        return s.getvalue().encode('utf-8-sig'),'text/csv; charset=utf-8',f'{lotno(lf)}-complete-data.csv'
    else: raise ValueError('Unknown export.')
    def safe(v):
        return "'"+v if isinstance(v,str) and v.lstrip().startswith(('=','+','-','@','\t','\r')) else v
    s=io.StringIO(); w=csv.writer(s); w.writerow(heads); w.writerows([safe(v) for v in r] for r in data)
    return s.getvalue().encode('utf-8-sig'),'text/csv; charset=utf-8',f'{name}{suffix}.csv'

class Handler(BaseHTTPRequestHandler):
    def output(self,body,status=200,ctype='text/html; charset=utf-8',extra=()):
        if isinstance(body,str): body=body.encode('utf-8')
        extra_list=list(extra)
        ae=self.headers.get('Accept-Encoding','')
        if 'gzip' in ae and len(body)>1024 and (ctype.startswith('text/') or 'json' in ctype):
            body=gzip.compress(body,compresslevel=5)
            extra_list.append(('Content-Encoding','gzip'))
            extra_list.append(('Vary','Accept-Encoding'))
        self.send_response(status); self.send_header('Content-Type',ctype); self.send_header('Content-Length',str(len(body))); self.send_header('Cache-Control','no-store'); self.send_header('X-Content-Type-Options','nosniff'); self.send_header('X-Frame-Options','DENY'); self.send_header('Referrer-Policy','same-origin')
        for k,v in extra_list: self.send_header(k,v)
        self.end_headers()
        if self.command!='HEAD': self.wfile.write(body)
    def do_HEAD(self): self.do_GET()
    def redirect(self,path,extra=()): self.output('',303,extra=[('Location',path),*extra])
    def session(self):
        try:
            ck=cookies.SimpleCookie(self.headers.get('Cookie','')); token=ck['erp'].value
            s=SESSIONS.get(token)
            if s and s['expires']>time.time(): return token,s
        except (KeyError,cookies.CookieError): pass
        return None,None
    def login(self,msg='',error=False):
        try:
            existing=cookies.SimpleCookie(self.headers.get('Cookie','')).get('login_csrf')
            value=existing.value if existing else ''
        except cookies.CookieError:
            value=''
        token=value if len(value)==43 and all(ch.isascii() and (ch.isalnum() or ch in '-_') for ch in value) else secrets.token_urlsafe(32)
        body=panel('Groundnut ERP', '<p class="muted">Sign in to your business workspace.</p><form method="post" action="/login">'+hidden('csrf',token)+field('name','Username')+field('password','Password','password')+'<button>Sign in</button></form>')
        self.output(layout('Login',body,msg=msg,error=error),extra=[('Set-Cookie',f'login_csrf={token}; HttpOnly; SameSite=Strict; Path=/')])
    def do_GET(self):
        u=urlsplit(self.path); page=u.path.strip('/') or 'dashboard'; q=parse_qs(u.query); _,s=self.session()
        if page=='favicon.ico': return self.output('',204)
        if page not in NAV and page not in ('invoice','quote','export','login'):
            return self.output('Not found',404)
        if not s: return self.login()
        if page=='login': return self.redirect('/dashboard')
        try:
            with connect() as c:
                if page=='export':
                    payload,ctype,fname=export(c,get(q,'name'),s,get(q,'person') or get(q,'lot'),get(q,'client'))
                    return self.output(payload,ctype=ctype,extra=[('Content-Disposition',f'attachment; filename="{fname}"')])
                if page=='invoice': return self.output(layout('Invoice',invoice(c,int(get(q,'id'))),s,s['csrf']))
                if page=='quote': return self.output(layout('Quote',quote_view(c,int(get(q,'id'))),s,s['csrf']))
                if page not in NAV: return self.output('Not found',404)
                self.output(layout(page,render(c,page,s,s['csrf'],q),s,s['csrf'],get(q,'msg'),get(q,'error')=='1'))
        except (ValueError,*DB_ERRORS) as e: self.output(layout('dashboard',panel('Error',esc(e)),s,s['csrf']),400)
    def do_POST(self):
        u=urlsplit(self.path); token,s=self.session()
        try:
            length=int(self.headers.get('Content-Length','0'))
            if length<0 or length>65536: return self.output('Invalid request size',400)
            f=parse_qs(self.rfile.read(length).decode('utf-8'),keep_blank_values=True)
            if u.path=='/login':
                ck=cookies.SimpleCookie(self.headers.get('Cookie','')); pre=ck.get('login_csrf')
                if not pre or not hmac.compare_digest(pre.value,get(f,'csrf')): return self.login('Session expired. Try again.',True)
                with connect() as c: r=c.execute('SELECT * FROM users WHERE name=?',(get(f,'name').lower(),)).fetchone()
                if not r or not hmac.compare_digest(r['hash'],password_hash(get(f,'password'),r['salt'])):
                    time.sleep(.5); return self.login('Invalid username or password.',True)
                if token: SESSIONS.pop(token,None)
                t=secrets.token_urlsafe(32); SESSIONS[t]={'name':r['name'],'role':r['role'],'csrf':secrets.token_urlsafe(32),'expires':time.time()+12*3600,'used_tokens':set()}
                return self.redirect('/dashboard',[('Set-Cookie',f'erp={t}; HttpOnly; SameSite=Strict; Path=/')])
            if not s or not hmac.compare_digest(get(f,'csrf'),s['csrf']): return self.output('Session expired or invalid request. Reload and sign in.',403)
            if u.path=='/logout':
                SESSIONS.pop(token,None); return self.redirect('/',[('Set-Cookie','erp=; Max-Age=0; HttpOnly; SameSite=Strict; Path=/')])
            if u.path!='/action': return self.output('Not found',404)
            dest={'purchase':'purchase','edit_purchase':'purchase','transfer':'raw','edit_transfer':'raw','production':'production','edit_production':'production','stock':'production','sale':'sales','edit_sale':'sales','void':'sales','payment':'ledger','edit_payment':'ledger','quote':'quotes','edit_quote':'quotes','send_quote':'quotes','staff_account':'staff','edit_staff_account':'staff','staff_entry':'staff','edit_staff_entry':'staff','user':'admin','change_password':'admin'}.get(get(f,'op'),'dashboard')
            rp=get(f,'return_person')
            extra_rp={'person':rp} if rp.isdigit() else {}
            stoken=get(f,'submit_token')
            used=s.setdefault('used_tokens',set())
            if stoken:
                if stoken in used:
                    return self.redirect('/'+dest+'?'+urlencode({**extra_rp,'msg':'Already submitted; duplicate request ignored.'}))
                if len(used)>500: used.clear()
                used.add(stoken)
            try:
                with connect() as c:
                    c.execute('BEGIN IMMEDIATE'); msg=action(c,f,s)
                return self.redirect('/'+dest+'?'+urlencode({**extra_rp,'msg':msg}))
            except (ValueError,*INTEGRITY_ERRORS,OverflowError,OSError,smtplib.SMTPException) as e:
                if stoken: used.discard(stoken)
                return self.redirect('/'+dest+'?'+urlencode({**extra_rp,'msg':str(e),'error':'1'}))
        except (ValueError,UnicodeError,cookies.CookieError): return self.output('Invalid request',400)

if __name__=='__main__':
    init()
    print(f'Groundnut ERP running on 0.0.0.0:{PORT}',flush=True)
    print('Database:',('PostgreSQL (DATABASE_URL)' if DATABASE_URL else DB),flush=True)
    print('Press Ctrl+C to stop. Keep this terminal open.',flush=True)
    try: ThreadingHTTPServer(('0.0.0.0', PORT), Handler).serve_forever()
    except KeyboardInterrupt: print('\nStopped.')
