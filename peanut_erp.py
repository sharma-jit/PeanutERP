#!/usr/bin/env python3
"""Groundnut ERP | Python 3.10+ | Run: python peanut_erp.py
Database: peanut_erp.sqlite3 beside this file (or DB_PATH env var).
"""
import sqlite3, os, secrets, hashlib, hmac, getpass, html, csv, io, time, sys, smtplib, re, ssl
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
DB_ERRORS=(sqlite3.Error,pgdb.Error) if pgdb else (sqlite3.Error,)
INTEGRITY_ERRORS=(sqlite3.IntegrityError,pgdb.IntegrityError) if pgdb else (sqlite3.IntegrityError,)
SESSIONS={}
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
CREATE TABLE IF NOT EXISTS purchases(id INTEGER PRIMARY KEY AUTOINCREMENT, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, supplier TEXT NOT NULL, material TEXT NOT NULL, grams INTEGER NOT NULL CHECK(grams>0), rate INTEGER NOT NULL, unit TEXT NOT NULL, base INTEGER NOT NULL, transport INTEGER NOT NULL, total INTEGER NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS transfers(id INTEGER PRIMARY KEY AUTOINCREMENT, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, grams INTEGER NOT NULL CHECK(grams>0), machine TEXT NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS production(id INTEGER PRIMARY KEY AUTOINCREMENT, transfer INTEGER NOT NULL UNIQUE REFERENCES transfers(id), day TEXT NOT NULL, shingdana INTEGER NOT NULL, fada INTEGER NOT NULL, kacchi_mungfali INTEGER NOT NULL DEFAULT 0, shells INTEGER NOT NULL, soil INTEGER NOT NULL, moisture INTEGER NOT NULL, waste INTEGER NOT NULL, expense INTEGER NOT NULL, stocked TEXT, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sales(id INTEGER PRIMARY KEY AUTOINCREMENT, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, customer TEXT NOT NULL, phone TEXT NOT NULL DEFAULT '', email TEXT NOT NULL DEFAULT '', product TEXT NOT NULL CHECK(product IN ('shingdana','fada','kacchi_mungfali')), grams INTEGER NOT NULL CHECK(grams>0), rate INTEGER NOT NULL, total INTEGER NOT NULL, actor TEXT NOT NULL, initial_paid INTEGER NOT NULL, voided TEXT, reason TEXT);
CREATE TABLE IF NOT EXISTS payments(id INTEGER PRIMARY KEY AUTOINCREMENT, day TEXT NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('purchase','sale')), ref INTEGER NOT NULL, amount INTEGER NOT NULL CHECK(amount>0), note TEXT NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS quotes(id INTEGER PRIMARY KEY AUTOINCREMENT, day TEXT NOT NULL, lot INTEGER NOT NULL REFERENCES lots(id), source_purchase INTEGER REFERENCES purchases(id), customer TEXT NOT NULL, phone TEXT NOT NULL DEFAULT '', email TEXT NOT NULL DEFAULT '', product TEXT NOT NULL CHECK(product IN ('shingdana','fada','kacchi_mungfali')), grams INTEGER NOT NULL CHECK(grams>0), rate INTEGER NOT NULL, total INTEGER NOT NULL, notes TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'Draft', sent_at TEXT, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY AUTOINCREMENT, stamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, actor TEXT NOT NULL, action TEXT NOT NULL, detail TEXT NOT NULL);
'''

PG_SCHEMA='''
CREATE TABLE IF NOT EXISTS users(name TEXT PRIMARY KEY, salt TEXT NOT NULL, hash TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN ('admin','staff')));
CREATE TABLE IF NOT EXISTS lots(id SERIAL PRIMARY KEY);
CREATE TABLE IF NOT EXISTS purchases(id SERIAL PRIMARY KEY, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, supplier TEXT NOT NULL, material TEXT NOT NULL, grams BIGINT NOT NULL CHECK(grams>0), rate BIGINT NOT NULL, unit TEXT NOT NULL, base BIGINT NOT NULL, transport BIGINT NOT NULL, total BIGINT NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS transfers(id SERIAL PRIMARY KEY, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, grams BIGINT NOT NULL CHECK(grams>0), machine TEXT NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS production(id SERIAL PRIMARY KEY, transfer INTEGER NOT NULL UNIQUE REFERENCES transfers(id), day TEXT NOT NULL, shingdana BIGINT NOT NULL, fada BIGINT NOT NULL, kacchi_mungfali BIGINT NOT NULL DEFAULT 0, shells BIGINT NOT NULL, soil BIGINT NOT NULL, moisture BIGINT NOT NULL, waste BIGINT NOT NULL, expense BIGINT NOT NULL, stocked TEXT, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sales(id SERIAL PRIMARY KEY, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, customer TEXT NOT NULL, phone TEXT NOT NULL DEFAULT '', email TEXT NOT NULL DEFAULT '', product TEXT NOT NULL CHECK(product IN ('shingdana','fada','kacchi_mungfali')), grams BIGINT NOT NULL CHECK(grams>0), rate BIGINT NOT NULL, total BIGINT NOT NULL, actor TEXT NOT NULL, initial_paid BIGINT NOT NULL, voided TEXT, reason TEXT);
CREATE TABLE IF NOT EXISTS payments(id SERIAL PRIMARY KEY, day TEXT NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('purchase','sale')), ref INTEGER NOT NULL, amount BIGINT NOT NULL CHECK(amount>0), note TEXT NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS quotes(id SERIAL PRIMARY KEY, day TEXT NOT NULL, lot INTEGER NOT NULL REFERENCES lots(id), source_purchase INTEGER REFERENCES purchases(id), customer TEXT NOT NULL, phone TEXT NOT NULL DEFAULT '', email TEXT NOT NULL DEFAULT '', product TEXT NOT NULL CHECK(product IN ('shingdana','fada','kacchi_mungfali')), grams BIGINT NOT NULL CHECK(grams>0), rate BIGINT NOT NULL, total BIGINT NOT NULL, notes TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'Draft', sent_at TEXT, actor TEXT NOT NULL);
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

class PgConn:
    def __init__(self,raw): self.raw=raw
    def __enter__(self): return self
    def __exit__(self,exc_type,exc,tb):
        try:
            if exc_type: self.raw.rollback()
            else: self.raw.commit()
        finally: self.raw.close()
    def execute(self,sql,args=()):
        s=sql.strip()
        if s.upper()=='BEGIN IMMEDIATE':
            cur=self.raw.cursor(); cur.execute('BEGIN'); return PgCursor(cur)
        pg_sql=sql.replace('?','%s')
        upper=s.upper()
        is_ins_id=upper.startswith('INSERT INTO ') and not upper.startswith('INSERT INTO USERS') and 'RETURNING' not in upper
        if is_ins_id: pg_sql+=' RETURNING id'
        cur=self.raw.cursor()
        cur.execute(pg_sql,tuple(args))
        lid=cur.fetchone()[0] if is_ins_id else None
        return PgCursor(cur,lid)
    def executescript(self,script):
        cur=self.raw.cursor()
        for stmt in script.split(';'):
            if stmt.strip(): cur.execute(stmt)

def connect():
    if DATABASE_URL:
        if not pgdb: raise RuntimeError('pg8000 is required when DATABASE_URL is set.')
        u=urlsplit(DATABASE_URL)
        q=parse_qs(u.query)
        sslmode=q.get('sslmode',[''])[0].lower()
        host=u.hostname or 'localhost'
        use_ssl=sslmode!='disable' and (sslmode in ('require','verify-ca','verify-full','prefer') or host not in ('localhost','127.0.0.1'))
        ctx=ssl.create_default_context() if use_ssl else None
        return PgConn(pgdb.connect(user=unquote(u.username or ''),password=unquote(u.password or ''),host=host,port=u.port or 5432,database=u.path.lstrip('/'),ssl_context=ctx,timeout=15))
    c=sqlite3.connect(DB, timeout=15); c.row_factory=sqlite3.Row; c.execute('PRAGMA foreign_keys=ON'); return c

def password_hash(p,s): return hashlib.pbkdf2_hmac('sha256',p.encode(),bytes.fromhex(s),310000).hex()
def add_user(c,name,pw,role):
    if len(pw)<10: raise ValueError('Password must have at least 10 characters.')
    s=secrets.token_hex(16); c.execute('INSERT INTO users VALUES(?,?,?,?)',(name,s,password_hash(pw,s),role))

def migrate(c):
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

def init():
    with connect() as c:
        if DATABASE_URL:
            c.executescript(PG_SCHEMA)
        else:
            c.executescript(SCHEMA)
            migrate(c)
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
    if len(v)<7 or len(v)>20 or not re.fullmatch(r'[0-9+\-\s()]+',v):
        raise ValueError('Enter a valid phone number (7-20 digits).')
    return v
def email_val(f):
    v=get(f,'email')
    if not v: return ''
    if len(v)>160 or not re.fullmatch(r'[^@\s]+@[^@\s]+\.[^@\s]+',v):
        raise ValueError('Enter a valid email address or leave it blank.')
    return v

def day(f,key='day'):
    d=get(f,key)
    if date.fromisoformat(d).isoformat()!=d: raise ValueError('Invalid date.')
    if d>today_iso(): raise ValueError('Transaction date cannot be in the future.')
    return d

def select_record(c,table,i):
    assert table in ('lots','purchases','transfers','production','sales','payments','quotes')
    r=c.execute(f'SELECT * FROM {table} WHERE id=?',(i,)).fetchone()
    if not r: raise ValueError('Record not found.')
    return r

def add_payment(c,k,i,d,a,n,actor):
    r=select_record(c,'purchases' if k=='purchase' else 'sales',i)
    if k=='sale' and r['voided']: raise ValueError('This invoice is cancelled.')
    if d<r['day']: raise ValueError('Payment date cannot precede transaction date.')
    if a<=0 or a>r['total']-paid(c,k,i): raise ValueError('Payment must be positive and not greater than remaining balance.')
    c.execute('INSERT INTO payments(day,kind,ref,amount,note,actor) VALUES(?,?,?,?,?,?)',(d,k,i,a,n,actor))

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
        d=day(f); supplier=required(f,'supplier'); material=required(f,'material'); u=get(f,'unit'); g=grams(get(f,'weight'),u); rate=cash(get(f,'rate')); transport=cash(get(f,'transport','0')); payment=cash(get(f,'payment','0'))
        if not g or not rate: raise ValueError('Weight and rate must be positive.')
        base=amount(g,rate,u); total=base+transport
        if payment>total: raise ValueError('Payment cannot exceed purchase cost.')
        l=get(f,'lot','new')
        if l=='new': l=c.execute('INSERT INTO lots DEFAULT VALUES').lastrowid
        else:
            l=int(l); select_record(c,'lots',l)
            if scalar(c,'SELECT COUNT(*) FROM transfers WHERE lot=?',(l,)): raise ValueError('Cannot add purchases to a lot after production has started. Create a new lot.')
            if scalar(c,'SELECT COUNT(*) FROM purchases WHERE lot=? AND material<>?',(l,material)): raise ValueError('Use the same material name for this lot.')
        i=c.execute('INSERT INTO purchases(lot,day,supplier,material,grams,rate,unit,base,transport,total,actor) VALUES(?,?,?,?,?,?,?,?,?,?,?)',(l,d,supplier,material,g,rate,u,base,transport,total,a)).lastrowid
        if payment: add_payment(c,'purchase',i,d,payment,'Initial payment',a)
        q_rate=max(1,rate//100 if u=='qtl' else rate)
        q_total=amount(g,q_rate,'kg')
        q_id=c.execute('INSERT INTO quotes(day,lot,source_purchase,customer,phone,email,product,grams,rate,total,notes,status,actor) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',(d,l,i,'Customer (update before sending)','','','shingdana',g,q_rate,q_total,f'Auto-created from {purchase_no(i)} ({lotno(l)})','Draft',a)).lastrowid
        audit(c,a,op,purchase_no(i)+' / '+lotno(l)+' / '+quote_no(q_id))
        return f'Purchase saved and draft {quote_no(q_id)} created in Quotes.'
    if op=='edit_purchase':
        require_admin(role); i=int(get(f,'id')); old=select_record(c,'purchases',i)
        d=day(f); supplier=required(f,'supplier'); material=required(f,'material'); u=get(f,'unit'); g=grams(get(f,'weight'),u); rate=cash(get(f,'rate')); transport=cash(get(f,'transport','0'))
        if not g or not rate: raise ValueError('Weight and rate must be positive.')
        base=amount(g,rate,u); total=base+transport
        if total<paid(c,'purchase',i): raise ValueError('Total cannot be less than already paid amount.')
        min_t=c.execute('SELECT MIN(day) FROM transfers WHERE lot=?',(old['lot'],)).fetchone()[0]
        if min_t and d>min_t: raise ValueError('Purchase date cannot be after transfer date.')
        c.execute('UPDATE purchases SET day=?,supplier=?,material=?,grams=?,rate=?,unit=?,base=?,transport=?,total=? WHERE id=?',(d,supplier,material,g,rate,u,base,transport,total,i))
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
        l=int(get(f,'lot')); select_record(c,'lots',l); p=get(f,'product'); d=day(f); customer=required(f,'customer'); phone=phone_val(f,True); email=email_val(f); g=grams(get(f,'weight')); rate=cash(get(f,'rate')); payment=cash(get(f,'payment','0'))
        if p not in PRODUCTS or g<=0 or rate<=0: raise ValueError('Select product and enter positive weight and rate.')
        if g>available(c,l,p): raise ValueError('Sale exceeds available stock for this lot and product.')
        if d<scalar(c,'SELECT MAX(p.stocked) FROM production p JOIN transfers t ON t.id=p.transfer WHERE t.lot=?',(l,)): raise ValueError('Sale date precedes latest finished-stock transfer for this lot.')
        total=amount(g,rate,'kg')
        if payment>total: raise ValueError('Payment cannot exceed invoice total.')
        i=c.execute('INSERT INTO sales(lot,day,customer,phone,email,product,grams,rate,total,actor,initial_paid) VALUES(?,?,?,?,?,?,?,?,?,?,?)',(l,d,customer,phone,email,p,g,rate,total,a,payment)).lastrowid
        if payment: add_payment(c,'sale',i,d,payment,'Initial payment',a)
        audit(c,a,op,inv(i)); return inv(i)+' saved; stock and customer ledger updated.'
    if op=='edit_sale':
        require_admin(role); i=int(get(f,'id')); old=select_record(c,'sales',i)
        if old['voided']: raise ValueError('Cancelled invoices cannot be edited.')
        d=day(f); customer=required(f,'customer'); phone=phone_val(f,True); email=email_val(f); p=get(f,'product'); g=grams(get(f,'weight')); rate=cash(get(f,'rate'))
        if p not in PRODUCTS or g<=0 or rate<=0: raise ValueError('Select product and enter positive weight and rate.')
        total=amount(g,rate,'kg')
        if total<paid(c,'sale',i): raise ValueError('Invoice total cannot be less than already received payments.')
        if d<scalar(c,'SELECT MAX(p.stocked) FROM production p JOIN transfers t ON t.id=p.transfer WHERE t.lot=?',(old['lot'],)): raise ValueError('Sale date precedes finished-stock transfer.')
        c.execute('UPDATE sales SET day=?,customer=?,phone=?,email=?,product=?,grams=?,rate=?,total=? WHERE id=?',(d,customer,phone,email,p,g,rate,total,i))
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
        l=int(get(f,'lot')); select_record(c,'lots',l); d=day(f); customer=required(f,'customer'); phone=phone_val(f,True); email=email_val(f); p=get(f,'product'); g=grams(get(f,'weight')); rate=cash(get(f,'rate')); notes=get(f,'notes')
        if p not in PRODUCTS or g<=0 or rate<=0: raise ValueError('Select product and enter positive weight and rate.')
        total=amount(g,rate,'kg')
        i=c.execute('INSERT INTO quotes(day,lot,customer,phone,email,product,grams,rate,total,notes,status,actor) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',(d,l,customer,phone,email,p,g,rate,total,notes,'Draft',a)).lastrowid
        audit(c,a,op,quote_no(i)); return quote_no(i)+' created.'
    if op=='edit_quote':
        require_admin(role); i=int(get(f,'id')); select_record(c,'quotes',i)
        l=int(get(f,'lot')); select_record(c,'lots',l); d=day(f); customer=required(f,'customer'); phone=phone_val(f,True); email=email_val(f); p=get(f,'product'); g=grams(get(f,'weight')); rate=cash(get(f,'rate')); notes=get(f,'notes')
        if p not in PRODUCTS or g<=0 or rate<=0: raise ValueError('Select product and enter positive weight and rate.')
        total=amount(g,rate,'kg')
        c.execute('UPDATE quotes SET day=?,lot=?,customer=?,phone=?,email=?,product=?,grams=?,rate=?,total=?,notes=? WHERE id=?',(d,l,customer,phone,email,p,g,rate,total,notes,i))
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
    if op=='user':
        require_admin(role)
        name=required(f,'name').lower()
        if not name.isascii() or not name.replace('_','').replace('-','').isalnum(): raise ValueError('Use letters, numbers, underscore or hyphen in username.')
        add_user(c,name,get(f,'password'),'staff'); audit(c,a,op,name); return 'Staff account created.'
    raise ValueError('Unknown operation.')

CSS="""*{box-sizing:border-box}body{margin:0;background:#f3f5f0;color:#172d25;font:15px system-ui,sans-serif}a{color:inherit;text-decoration:none}aside{position:fixed;inset:0 auto 0 0;width:240px;background:#183b30;color:#eef6ee;padding:24px 14px;overflow:auto}.brand{font-size:23px;font-weight:800;padding:0 12px 26px;letter-spacing:-.7px}.brand small{display:block;color:#a7c1b3;font-size:12px;letter-spacing:0;font-weight:400;margin-top:4px}nav a{display:block;padding:11px 12px;border-radius:8px;color:#cfdfd6;margin:2px 0}nav a:hover,nav .active{background:#355b49;color:#fff}main{margin-left:240px;padding:28px 36px;max-width:1700px}header{display:flex;justify-content:space-between;align-items:center;gap:12px;margin-bottom:24px}h1{font-size:30px;letter-spacing:-1px;margin:0}h2{font-size:19px;margin:0 0 16px}h3{font-size:16px}.muted,small{color:#647869}.panel,.metric{background:#fff;border:1px solid #dce5dc;border-radius:14px;padding:20px;box-shadow:0 3px 12px #173b3008;margin-bottom:20px}.metrics{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:14px}.metric strong{display:block;font-size:25px;margin-top:9px;letter-spacing:-.6px}.metric{border-top:4px solid #48805c}form.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(195px,1fr));gap:15px;align-items:end}label{display:grid;font-size:13px;font-weight:650;gap:6px}label.chk{display:flex;align-items:center;gap:8px;min-height:40px}label.chk input{width:auto;min-height:auto}input,select,button{font:inherit;border-radius:8px;min-height:40px;padding:9px 11px}input,select{width:100%;border:1px solid #cbd8cb;background:#fbfcfa;color:#172d25}button,.btn{background:#246247;color:white;border:0;font-weight:650;cursor:pointer;border-radius:8px;padding:10px 14px;display:inline-block}button:hover,.btn:hover{background:#173e2c}.secondary{background:#e6eee5;color:#274435}.danger{background:#a74336}.tablewrap{overflow:auto}table{width:100%;border-collapse:collapse;text-align:left;white-space:nowrap;font-size:13px}th{background:#edf3eb;color:#496452;font-weight:700;padding:12px 10px}td{border-bottom:1px solid #e6ece6;padding:12px 10px}tr:last-child td{border-bottom:0}.note{background:#eaf4e9;border-left:4px solid #438058;padding:12px 16px;border-radius:8px;margin:0 0 20px}.error{background:#fbeae6;border-color:#b34b3a}.status{font-weight:650;color:#246247}.warning{color:#a25022}.inline{display:flex;gap:8px;align-items:center}.inline input{min-width:130px}.login{max-width:440px;margin:9vh auto;padding:24px}.login main{margin:0;padding:0}.login label{margin-bottom:15px}.login button{width:100%}.actions{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:12px}.summary{background:#eaf4e9;border-radius:8px;padding:10px;align-self:stretch;color:#21492f;font-weight:650}.bar{height:10px;background:#e6eee5;border-radius:20px;overflow:hidden}.bar i{display:block;height:100%;background:#548569}.footer{font-size:12px;color:#839184;padding:20px 0}.logout{margin-top:20px}.logout button{background:#355b49;width:100%}@media(max-width:760px){aside{position:static;width:auto;padding:12px}nav{display:flex;overflow:auto;gap:4px}nav a{white-space:nowrap}.brand{padding:5px 10px}.logout{margin:8px}.logout button{width:auto}main{margin:0;padding:20px 12px}h1{font-size:24px}header{align-items:start}.metric strong{font-size:23px}}@media print{aside,.actions,form,button,header .muted{display:none}main{margin:0;padding:0}.panel{box-shadow:none}}"""
JS="""function calc(){let f=document.querySelector('[data-calc]');if(!f)return;let n=k=>Number(f.elements[k]?.value||0);if(f.dataset.calc==='purchase'){let t=n('weight')*n('rate')+n('transport');f.querySelector('.summary').textContent='Total ₹'+t.toLocaleString('en-IN',{maximumFractionDigits:2})+'  ·  Due ₹'+(t-n('payment')).toLocaleString('en-IN',{maximumFractionDigits:2});}if(f.dataset.calc==='sale'||f.dataset.calc==='quote'){let o=f.elements.lot?.selectedOptions[0];let stock=o?.dataset[f.elements.product.value];let t=n('weight')*100*n('rate');let pre=stock!==undefined?'Available '+stock+' QTL  ·  ':'';f.querySelector('.summary').textContent=pre+'Total ₹'+t.toLocaleString('en-IN',{maximumFractionDigits:2})+(f.elements.payment?'  ·  Due ₹'+(t-n('payment')).toLocaleString('en-IN',{maximumFractionDigits:2}):'');}if(f.dataset.calc==='production'){let o=f.elements.transfer?.selectedOptions[0];let inp=Number(o?.dataset.weight||f.dataset.input||0);let t=['shingdana','fada','kacchi_mungfali','shells','soil','moisture','waste'].reduce((s,k)=>s+n(k),0);let rem=inp-t;f.querySelector('.summary').textContent='Input '+inp+' QTL  ·  Entered '+t.toFixed(5)+' QTL'+(rem>0?'  ·  '+rem.toFixed(5)+' QTL auto-added to wastage':'');}}document.addEventListener('input',calc);document.addEventListener('change',calc);document.addEventListener('DOMContentLoaded',calc);"""
NAV={'dashboard':'Dashboard / डैशबोर्ड','purchase':'Purchases / खरीद','raw':'Raw Material / कच्चा माल','production':'Production / उत्पादन','stock':'Finished Goods / तैयार माल','sales':'Sales / बिक्री','quotes':'Quotes / कोटेशन','ledger':'Payments & Ledgers','reports':'Profit & Reports','admin':'Administration'}

def hidden(k,v): return f'<input type="hidden" name="{esc(k)}" value="{esc(v)}">'
def field(k,label,typ='text',value='',step='0.01',minimum='0',req=True):
    attrs=f' step="{step}" min="{minimum}"' if typ=='number' else ''
    req_attr=' required' if req else ''
    return f'<label>{esc(label)}<input name="{k}" type="{typ}" value="{esc(value)}"{attrs}{req_attr}></label>'
def sel(k,label,options,selected=None):
    opts=[]
    for v,t,attrs in options:
        s_attr=' selected' if selected is not None and str(v)==str(selected) else ''
        opts.append(f'<option value="{esc(v)}" {attrs}{s_attr}>{esc(t)}</option>')
    return f'<label>{esc(label)}<select name="{k}" required>'+''.join(opts)+'</select></label>'
def form(op,csrf,inner,btn,calc='',inline=False,extra_attrs=''):
    return f'<form method="post" action="/action" class="{"inline" if inline else "grid"}" data-calc="{calc}" {extra_attrs}>'+hidden('csrf',csrf)+hidden('op',op)+inner+f'<button type="submit">{esc(btn)}</button></form>'
def panel(title,body): return '<section class="panel"><h2>'+esc(title)+'</h2>'+body+'</section>'
def table(headers,data):
    return '<div class="tablewrap"><table><thead><tr>'+''.join('<th>'+esc(h)+'</th>' for h in headers)+'</tr></thead><tbody>'+(''.join('<tr>'+''.join('<td>'+str(v)+'</td>' for v in row)+'</tr>' for row in data) if data else f'<tr><td colspan="{len(headers)}" class="muted">No records yet.</td></tr>')+'</tbody></table></div>'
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

def purchase_table(c,user):
    headers=['Purchase','Date','Lot','Supplier','Material','Weight','Rate','Material cost','Transport','Total','Paid','Due']
    if user['role']=='admin': headers.append('Actions')
    data=[]
    for r in purchase_rows(c):
        row=[purchase_no(r['id']),r['day'],lotno(r['lot']),esc(r['supplier']),esc(r['material']),qty(r['grams']),money(r['rate'])+'/'+r['unit'],money(r['base']),money(r['transport']),money(r['total']),money(paid(c,'purchase',r['id'])),due(r['total']-paid(c,'purchase',r['id']))]
        if user['role']=='admin': row.append(edit_btn('purchase',r['id']))
        data.append(row)
    return table(headers,data)

def stock_table(c):
    return table(['Lot','Product','Received','Sold','Available'],[[lotno(l),PRODUCTS[p],qty(produced(c,l,p)),qty(sold(c,l,p)),status(qty(available(c,l,p)))] for l in all_lots(c) for p in PROD_COLS if produced(c,l,p) or sold(c,l,p)])

def sales_table(c,user,csrf):
    data=[]
    for r in sales_rows(c):
        i=r['id']; p=paid(c,'sale',i)
        contact=esc(r['phone'] or '-')+(f'<br><small>{esc(r["email"])}</small>' if r['email'] else '')
        controls=[f'<a class="btn secondary" href="/invoice?id={i}">Invoice</a>']
        if user['role']=='admin' and not r['voided']:
            controls.append(edit_btn('sales',i))
            if not p:
                controls.append(form('void',csrf,hidden('id',i)+field('reason','Cancellation reason'),'Cancel',inline=True))
        data.append([inv(i),r['day'],esc(r['customer']),contact,lotno(r['lot']),PRODUCTS[r['product']],qty(r['grams']),money(r['rate'])+'/kg',money(r['total']),money(r['initial_paid']),money(r['total']-r['initial_paid']),money(p),money(r['total']-p),esc('Cancelled: '+r['reason']) if r['voided'] else status('Active'),'<div class="inline">'+''.join(controls)+'</div>'])
    return table(['Invoice','Date','Customer','Contact','Lot','Product','Weight','Rate','Total','Initial receipt','Initial credit','Total received','Balance*','Status','Actions'],data)+'<small>* Cancelled invoices are excluded from outstanding balances and reports.</small>'

def ledger(c,k):
    rec=purchase_rows(c) if k=='purchase' else [r for r in sales_rows(c) if not r['voided']]; name='supplier' if k=='purchase' else 'customer'; agg={}
    for r in rec:
        a=agg.setdefault(r[name],[0,0]); a[0]+=r['total']; a[1]+=paid(c,k,r['id'])
    return rec,table([name.title(),'Total','Paid / received','Outstanding'],[[esc(n),money(v[0]),money(v[1]),due(v[0]-v[1])] for n,v in sorted(agg.items())])

def report_rows(c):
    out=[]
    for l in all_lots(c):
        cost=scalar(c,'SELECT SUM(total) FROM purchases WHERE lot=?',(l,))
        exp=scalar(c,'SELECT SUM(p.expense) FROM production p JOIN transfers t ON t.id=p.transfer WHERE t.lot=?',(l,))
        rev=scalar(c,'SELECT SUM(total) FROM sales WHERE lot=? AND voided IS NULL',(l,))
        remaining=raw(c,l)+wip(c,l)+pending(c,l)+sum(available(c,l,p) for p in PROD_COLS)
        out.append((l,cost,exp,rev,remaining,rev-cost-exp))
    return out

def render(c,page,user,csrf,q=None):
    ls=all_lots(c); body=''; q=q or {}; is_admin=user['role']=='admin'
    edit_id=int(get(q,'edit')) if is_admin and get(q,'edit').isdigit() else None
    if page=='dashboard':
        pur=sum(r['total'] for r in purchase_rows(c)); pay=sum(paid(c,'purchase',r['id']) for r in purchase_rows(c)); sr=[r for r in sales_rows(c) if not r['voided']]; rev=sum(r['total'] for r in sr); rec=sum(paid(c,'sale',r['id']) for r in sr)
        metrics=[('Raw stock',qty(sum(raw(c,l) for l in ls))),('In production',qty(sum(wip(c,l)+pending(c,l) for l in ls))),('Shingdana ready',qty(sum(available(c,l,'shingdana') for l in ls))),('Fada ready',qty(sum(available(c,l,'fada') for l in ls))),('Small peanuts ready',qty(sum(available(c,l,'kacchi_mungfali') for l in ls))),('Total purchases',money(pur)),('Total sales',money(rev)),('Supplier payable',money(pur-pay)),('Customer receivable',money(rev-rec))]
        body='<div class="metrics">'+''.join(metric(k,v) for k,v in metrics)+'</div>'
        body+=panel('Quick actions','<div class="actions"><a class="btn" href="/purchase">+ New purchase</a><a class="btn" href="/raw">Shift to production</a><a class="btn" href="/sales">+ New sale</a><a class="btn" href="/quotes">Quotes</a><a class="btn secondary" href="/export?name=dashboard_pdf">Download PDF</a></div>')
        body+=panel('Finished goods by lot',stock_table(c))
    elif page=='purchase':
        if edit_id:
            r=select_record(c,'purchases',edit_id)
            w_val=qtl_str(r['grams']) if r['unit']=='qtl' else f'{Decimal(r["grams"])/1000:.3f}'.rstrip('0').rstrip('.')
            body+=panel('Edit '+purchase_no(r['id']),form('edit_purchase',csrf,hidden('id',r['id'])+dt(r['day'])+field('supplier','Supplier name / व्यक्ति का नाम','text',r['supplier'])+field('material','Material','text',r['material'])+sel('unit','Weight and rate unit',[('qtl','QTL / ₹ per quintal',''),('kg','KG / ₹ per kg','')],r['unit'])+weight('Weight in selected unit',w_val)+field('rate','Purchase rate (₹)','number',rupees_str(r['rate']))+field('transport','Transport / other purchase cost (₹)','number',rupees_str(r['transport']))+'<a class="btn secondary" href="/purchase">Cancel</a>','Save changes'))
        options=[('new','Create new lot','')]+lot_options(c,lambda l:not scalar(c,'SELECT COUNT(*) FROM transfers WHERE lot=?',(l,)))
        body+=panel('New purchase / नई खरीद',form('purchase',csrf,dt()+sel('lot','Lot number',options)+field('supplier','Supplier name / व्यक्ति का नाम')+field('material','Material','text','Groundnut / मूंगफली')+sel('unit','Weight and rate unit',[('qtl','QTL / ₹ per quintal',''),('kg','KG / ₹ per kg','')])+weight('Weight in selected unit')+field('rate','Purchase rate (₹)','number')+field('transport','Transport / other purchase cost (₹)','number','0')+payment_field()+'<div class="summary"></div>','Save purchase','purchase'))+panel('Purchase register',purchase_table(c,user))
    elif page=='raw':
        if edit_id:
            r=select_record(c,'transfers',edit_id)
            body+=panel('Edit '+batch(r['id']),form('edit_transfer',csrf,hidden('id',r['id'])+dt(r['day'])+weight('Weight (QTL)',qtl_str(r['grams']))+field('machine','Machine / shift','text',r['machine'])+'<a class="btn secondary" href="/raw">Cancel</a>','Save changes'))
        data=[]
        for l in ls:
            g=scalar(c,'SELECT SUM(grams) FROM purchases WHERE lot=?',(l,)); used=g-raw(c,l)
            data.append([lotno(l),qty(g),qty(used),status(qty(g-used)),f'<div class="bar"><i style="width:{100*used/g if g else 0:.1f}%"></i></div>'])
        body+=panel('Shift to production / प्रोडक्शन में भेजें',form('transfer',csrf,dt()+sel('lot','Available raw lot',[(l,lotno(l)+' · '+qty(raw(c,l)),'') for l in ls if raw(c,l)>0])+weight()+field('machine','Machine / shift'),'Shift to production'))+panel('Raw material register',table(['Lot','Purchased','Shifted','Remaining','Processed share'],data))
        t_headers=['Batch','Lot','Date','Weight','Machine']
        if is_admin: t_headers.append('Actions')
        t_data=[]
        for tr in rows(c,'SELECT * FROM transfers ORDER BY id DESC'):
            row=[batch(tr['id']),lotno(tr['lot']),tr['day'],qty(tr['grams']),esc(tr['machine'])]
            if is_admin: row.append(edit_btn('raw',tr['id']))
            t_data.append(row)
        body+=panel('Transfer history',table(t_headers,t_data))
    elif page=='production':
        if edit_id:
            r=select_record(c,'production',edit_id); tr=select_record(c,'transfers',r['transfer'])
            prod_fields=''.join(field(k,label+' (QTL)','number',qtl_str(r[k]),'0.00001') for k,label in [('shingdana','Shingdana'),('fada','Fada'),('kacchi_mungfali','Small peanuts (Kacchi mungfali)'),('shells','Shells / छिलका'),('soil','Soil / मिट्टी'),('moisture','Moisture / नमी'),('waste','Other wastage')])
            stock_fld=dt(r['stocked'],'stocked','Stocked date') if r['stocked'] else ''
            body+=panel('Edit '+batch(r['transfer'])+' production',form('edit_production',csrf,hidden('id',r['id'])+dt(r['day'])+prod_fields+field('expense','Processing expenses (₹)','number',rupees_str(r['expense']))+stock_fld+'<div class="summary"></div><a class="btn secondary" href="/production">Cancel</a>','Save changes','production',extra_attrs=f'data-input="{tr["grams"]/100000}"'))
        ts=rows(c,'SELECT t.* FROM transfers t LEFT JOIN production p ON p.transfer=t.id WHERE p.id IS NULL ORDER BY t.id')
        opts=[(t['id'],batch(t['id'])+' · '+lotno(t['lot'])+' · '+qty(t['grams']),f'data-weight="{t["grams"]/100000}"') for t in ts]
        out_fields=''.join(field(k,label+' (QTL)','number','0','0.00001') for k,label in [('shingdana','Shingdana'),('fada','Fada'),('kacchi_mungfali','Small peanuts (Kacchi mungfali)'),('shells','Shells / छिलका'),('soil','Soil / मिट्टी'),('moisture','Moisture / नमी'),('waste','Other wastage')])
        chk='<label class="chk"><input type="checkbox" name="stock_now" value="1" checked>Immediately transfer finished goods to stock</label>'
        body+=panel('Record batch output / उत्पादन एंट्री',form('production',csrf,dt()+sel('transfer','Production batch',opts)+out_fields+field('expense','Processing expenses (₹)','number','0')+chk+'<div class="summary"></div>','Save output','production'))
        body+=panel('Awaiting processing',table(['Batch','Lot','Date','Input','Machine'],[[batch(t['id']),lotno(t['lot']),t['day'],qty(t['grams']),esc(t['machine'])] for t in ts]))
        data=[]
        for r in rows(c,'SELECT p.*,t.lot,t.grams,t.machine FROM production p JOIN transfers t ON t.id=p.transfer ORDER BY p.id DESC'):
            control=status('Stocked '+r['stocked']) if r['stocked'] else form('stock',csrf,hidden('id',r['id'])+dt(),'Transfer to good stock',inline=True)
            if is_admin: control=f'<div class="inline">{control}{edit_btn("production",r["id"])}</div>'
            data.append([batch(r['transfer']),lotno(r['lot']),r['day'],esc(r['machine']),qty(r['grams']),*[qty(r[k]) for k in ('shingdana','fada','kacchi_mungfali','shells','soil','moisture','waste')],money(r['expense']),control])
        body+=panel('Production history',table(['Batch','Lot','Date','Machine','Input','Shingdana','Fada','Small peanuts','Shells','Soil','Moisture','Waste','Expense','Status / action'],data))
    elif page=='stock':
        body='<div class="metrics">'+''.join(metric(PRODUCTS[p],qty(sum(available(c,l,p) for l in ls))) for p in PROD_COLS)+'</div>'+panel('Lot-wise finished goods register',stock_table(c))+'<div class="actions"><a class="btn" href="/sales">Create sale</a><a class="btn secondary" href="/quotes">Create quote</a></div>'
    elif page=='sales':
        if edit_id:
            r=select_record(c,'sales',edit_id)
            if not r['voided']:
                body+=panel('Edit '+inv(r['id']),form('edit_sale',csrf,hidden('id',r['id'])+dt(r['day'])+field('customer','Customer name','text',r['customer'])+field('phone','Customer phone','text',r['phone'])+field('email','Customer email (optional)','email',r['email'],req=False)+sel('product','Product',[(p,n,'') for p,n in PRODUCTS.items()],r['product'])+weight('Sold quantity (QTL)',qtl_str(r['grams']))+field('rate','Sale rate (₹ per KG)','number',rupees_str(r['rate']))+'<a class="btn secondary" href="/sales">Cancel</a>','Save changes'))
        opts=[(l,lotno(l)+' · Shingdana '+qty(available(c,l,'shingdana'))+' · Fada '+qty(available(c,l,'fada'))+' · Small '+qty(available(c,l,'kacchi_mungfali')),' '.join(f'data-{p}="{available(c,l,p)/100000}"' for p in PROD_COLS)) for l in ls if any(available(c,l,p)>0 for p in PROD_COLS)]
        body+=panel('New sale / नई बिक्री',form('sale',csrf,dt()+field('customer','Customer name')+field('phone','Customer phone')+field('email','Customer email (optional)','email','',req=False)+sel('lot','Lot number',opts)+sel('product','Product',[(p,n,'') for p,n in PRODUCTS.items()])+weight('Sold quantity (QTL)')+field('rate','Sale rate (₹ per KG)','number')+payment_field()+'<div class="summary"></div>','Save sale','sale'))+panel('Sales history',sales_table(c,user,csrf))
    elif page=='quotes':
        if edit_id:
            r=select_record(c,'quotes',edit_id)
            body+=panel('Edit '+quote_no(r['id']),form('edit_quote',csrf,hidden('id',r['id'])+dt(r['day'])+sel('lot','Lot number',lot_options(c),r['lot'])+field('customer','Customer name','text',r['customer'])+field('phone','Customer phone','text',r['phone'])+field('email','Customer email (optional)','email',r['email'],req=False)+sel('product','Product',[(p,n,'') for p,n in PRODUCTS.items()],r['product'])+weight('Quoted quantity (QTL)',qtl_str(r['grams']))+field('rate','Rate (₹ per KG)','number',rupees_str(r['rate']))+field('notes','Notes (optional)','text',r['notes'],req=False)+'<a class="btn secondary" href="/quotes">Cancel</a>','Save changes'))
        body+=panel('Create quote / नया कोटेशन',form('quote',csrf,dt()+sel('lot','Lot number',lot_options(c))+field('customer','Customer name')+field('phone','Customer phone')+field('email','Customer email (optional)','email','',req=False)+sel('product','Product',[(p,n,'') for p,n in PRODUCTS.items()])+weight('Quoted quantity (QTL)')+field('rate','Rate (₹ per KG)','number')+field('notes','Notes (optional)','text','',req=False)+'<div class="summary"></div>','Save quote','quote'))
        q_data=[]
        for r in rows(c,'SELECT * FROM quotes ORDER BY id DESC'):
            i=r['id']
            send_form=form('send_quote',csrf,hidden('id',i)+(field('email','','email',r['email'],req=True) if not r['email'] else ''),'Send Quote',inline=True)
            acts=[f'<a class="btn secondary" href="/quote?id={i}">View</a>']
            if is_admin: acts.append(edit_btn('quotes',i))
            acts.append(send_form)
            st=status('Sent'+(f' ({r["sent_at"]})' if r['sent_at'] else '')) if r['status']=='Sent' else esc(r['status'])
            q_data.append([quote_no(i),r['day'],lotno(r['lot']),esc(r['customer']),esc(r['phone'] or '-'),esc(r['email'] or '-'),PRODUCTS[r['product']],qty(r['grams']),money(r['rate'])+'/kg',money(r['total']),st,'<div class="inline">'+''.join(acts)+'</div>'])
        body+=panel('Quotes register',table(['Quote','Date','Lot','Customer','Phone','Email','Product','Weight','Rate','Total','Status','Actions'],q_data))
    elif page=='ledger':
        if edit_id:
            r=select_record(c,'payments',edit_id)
            body+=panel(f'Edit payment #{r["id"]}',form('edit_payment',csrf,hidden('id',r['id'])+dt(r['day'])+field('amount','Payment (₹)','number',rupees_str(r['amount']))+field('note','Payment method / reference','text',r['note'])+'<a class="btn secondary" href="/ledger">Cancel</a>','Save changes'))
        for k,title in [('purchase','Supplier payments / देनदारी'),('sale','Customer receipts / लेनदारी')]:
            rs,t=ledger(c,k); opts=[(r['id'],(purchase_no(r['id']) if k=='purchase' else inv(r['id']))+' · '+r['supplier' if k=='purchase' else 'customer']+' · Due '+money(r['total']-paid(c,k,r['id'])),'') for r in rs if r['total']>paid(c,k,r['id'])]
            body+=panel(title,t+form('payment',csrf,hidden('kind',k)+dt()+sel('ref','Outstanding transaction',opts)+field('amount','Payment (₹)','number')+field('note','Payment method / reference'),'Record payment'))
        p_headers=['Date','Type','Reference','Amount','Note','Recorded by']
        if is_admin: p_headers.append('Actions')
        p_data=[]
        for r in rows(c,'SELECT * FROM payments ORDER BY id DESC'):
            row=[r['day'],r['kind'],purchase_no(r['ref']) if r['kind']=='purchase' else inv(r['ref']),money(r['amount']),esc(r['note']),esc(r['actor'])]
            if is_admin: row.append(edit_btn('ledger',r['id']))
            p_data.append(row)
        body+=panel('Payment history',table(p_headers,p_data))
    elif page=='reports':
        rr=report_rows(c); body='<div class="note">Final lot profit is shown only after all raw, production and finished goods are cleared. Open lots show sales less total recorded lot costs (not final profit). Shells, soil, moisture and wastage are treated as non-saleable.</div>'
        body+=panel('Lot-wise profit & loss',table(['Lot','Purchase cost','Processing','Sales','Remaining / in process','Sales less costs','Final P/L'],[[lotno(l),money(cost),money(exp),money(rev),qty(rem),money(diff),money(diff) if rem==0 else 'Open lot'] for l,cost,exp,rev,rem,diff in rr]))
        body+=panel('Export registers','<div class="actions"><a class="btn" href="/export?name=dashboard_pdf">Dashboard PDF</a>'+''.join(f'<a class="btn secondary" href="/export?name={n}">{esc(n.title())} CSV</a>' for n in ('purchases','transfers','production','sales','quotes','payments','lots','stock','profit'))+'</div><small>CSV files use raw database units (grams and paise), except stock and profit exports which label their units. Backup the SQLite database while the application is closed.</small>')
    elif page=='admin':
        if not is_admin: return panel('Access denied','Only admin can manage users.')
        body=panel('Create staff account',form('user',csrf,field('name','Username')+field('password','Password (10+ characters)','password'),'Create staff'))+panel('Users',table(['Username','Role'],[[esc(r['name']),esc(r['role'])] for r in rows(c,'SELECT name,role FROM users ORDER BY name')]))+panel('Audit history',table(['Time (UTC)','User','Action','Details'],[[r['stamp'],esc(r['actor']),esc(r['action']),esc(r['detail'])] for r in rows(c,'SELECT * FROM audit ORDER BY id DESC LIMIT 200')]))
    return body

def layout(page,body,user=None,csrf='',msg='',error=False):
    notice=('<div class="note '+('error' if error else '')+'">'+esc(msg)+'</div>') if msg else ''
    if user:
        nav=''.join(f'<a class="{"active" if p==page else ""}" href="/{p}">{esc(n)}</a>' for p,n in NAV.items() if p!='admin' or user['role']=='admin')
        content='<aside><div class="brand">Groundnut ERP<small>Processing & inventory</small></div><nav>'+nav+'</nav><form method="post" action="/logout" class="logout">'+hidden('csrf',csrf)+'<button>Sign out</button></form></aside><main><header><h1>'+esc(NAV.get(page,page))+'</h1><span class="muted">'+esc(user['name'])+' · '+esc(user['role'])+'</span></header>'+notice+body+'<div class="footer">Groundnut ERP · SQLite database · 1 QTL = 100 KG</div></main>'
    else: content='<div class="login"><main>'+notice+body+'</main></div>'
    return '<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Groundnut ERP</title><style>'+CSS+'</style><script>'+JS+'</script></head><body>'+content+'</body></html>'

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
    content_ids=[]
    for p in pages:
        stream='\n'.join(p).encode('latin-1','replace')
        cid=len(objs)+2+len(pages)*2
        content_ids.append((stream,None))
    # Build page + content objects cleanly
    objs.append('') # placeholder for Pages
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

def export(c,name,user):
    if name=='dashboard_pdf':
        return build_dashboard_pdf(c,user),'application/pdf',f'groundnut-erp-dashboard-{today_iso()}.pdf'
    if name in ('purchases','transfers','production','sales','quotes','payments','lots'):
        cur=c.execute(f'SELECT * FROM {name} ORDER BY id'); heads=[d[0] for d in cur.description]; data=cur.fetchall()
    elif name=='stock':
        heads=['lot','raw_qtl','in_production_qtl','pending_stock_qtl','shingdana_qtl','fada_qtl','kacchi_mungfali_qtl']; data=[[lotno(l),raw(c,l)/100000,wip(c,l)/100000,pending(c,l)/100000,available(c,l,'shingdana')/100000,available(c,l,'fada')/100000,available(c,l,'kacchi_mungfali')/100000] for l in all_lots(c)]
    elif name=='profit':
        heads=['lot','purchase_rupees','processing_rupees','sales_rupees','remaining_qtl','sales_less_cost_rupees','final_profit_rupees']; data=[[lotno(l),cost/100,exp/100,rev/100,rem/100000,diff/100,diff/100 if not rem else 'Open'] for l,cost,exp,rev,rem,diff in report_rows(c)]
    else: raise ValueError('Unknown export.')
    def safe(v):
        return "'"+v if isinstance(v,str) and v.lstrip().startswith(('=','+','-','@','\t','\r')) else v
    s=io.StringIO(); w=csv.writer(s); w.writerow(heads); w.writerows([safe(v) for v in r] for r in data)
    return s.getvalue().encode('utf-8-sig'),'text/csv; charset=utf-8',f'{name}.csv'

class Handler(BaseHTTPRequestHandler):
    def output(self,body,status=200,ctype='text/html; charset=utf-8',extra=()):
        if isinstance(body,str): body=body.encode('utf-8')
        self.send_response(status); self.send_header('Content-Type',ctype); self.send_header('Content-Length',str(len(body))); self.send_header('Cache-Control','no-store'); self.send_header('X-Content-Type-Options','nosniff'); self.send_header('X-Frame-Options','DENY'); self.send_header('Referrer-Policy','same-origin')
        for k,v in extra: self.send_header(k,v)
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
                    payload,ctype,fname=export(c,get(q,'name'),s)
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
                t=secrets.token_urlsafe(32); SESSIONS[t]={'name':r['name'],'role':r['role'],'csrf':secrets.token_urlsafe(32),'expires':time.time()+12*3600}
                return self.redirect('/dashboard',[('Set-Cookie',f'erp={t}; HttpOnly; SameSite=Strict; Path=/')])
            if not s or not hmac.compare_digest(get(f,'csrf'),s['csrf']): return self.output('Session expired or invalid request. Reload and sign in.',403)
            if u.path=='/logout':
                SESSIONS.pop(token,None); return self.redirect('/',[('Set-Cookie','erp=; Max-Age=0; HttpOnly; SameSite=Strict; Path=/')])
            if u.path!='/action': return self.output('Not found',404)
            dest={'purchase':'purchase','edit_purchase':'purchase','transfer':'raw','edit_transfer':'raw','production':'production','edit_production':'production','stock':'production','sale':'sales','edit_sale':'sales','void':'sales','payment':'ledger','edit_payment':'ledger','quote':'quotes','edit_quote':'quotes','send_quote':'quotes','user':'admin'}.get(get(f,'op'),'dashboard')
            try:
                with connect() as c:
                    c.execute('BEGIN IMMEDIATE'); msg=action(c,f,s)
                return self.redirect('/'+dest+'?'+urlencode({'msg':msg}))
            except (ValueError,*INTEGRITY_ERRORS,OverflowError,OSError,smtplib.SMTPException) as e:
                return self.redirect('/'+dest+'?'+urlencode({'msg':str(e),'error':'1'}))
        except (ValueError,UnicodeError,cookies.CookieError): return self.output('Invalid request',400)

if __name__=='__main__':
    init()
    print(f'Groundnut ERP running on 0.0.0.0:{PORT}',flush=True)
    print('Database:',('PostgreSQL (DATABASE_URL)' if DATABASE_URL else DB),flush=True)
    print('Press Ctrl+C to stop. Keep this terminal open.',flush=True)
    try: ThreadingHTTPServer(('0.0.0.0', PORT), Handler).serve_forever()
    except KeyboardInterrupt: print('\nStopped.')
