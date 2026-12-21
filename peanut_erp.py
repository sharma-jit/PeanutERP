#!/usr/bin/env python3
"""Groundnut ERP | Python 3.10+ | Run: python peanut_erp.py
Local-only application. Database: peanut_erp.sqlite3 beside this file.
First run prompts for admin password. Back up database while app is stopped.
"""
import sqlite3, os, secrets, hashlib, hmac, getpass, html, csv, io, time, sys
from pathlib import Path
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from datetime import date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit, urlencode
from http import cookies

DB=Path(__file__).resolve().with_name('peanut_erp.sqlite3')
PORT=8000
SESSIONS={}
PRODUCTS={'shingdana':'Shingdana / शिंगदाना','fada':'Fada / फाड़े'}
SCHEMA='''
CREATE TABLE IF NOT EXISTS users(name TEXT PRIMARY KEY, salt TEXT NOT NULL, hash TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN ('admin','staff')));
CREATE TABLE IF NOT EXISTS lots(id INTEGER PRIMARY KEY AUTOINCREMENT);
CREATE TABLE IF NOT EXISTS purchases(id INTEGER PRIMARY KEY AUTOINCREMENT, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, supplier TEXT NOT NULL, material TEXT NOT NULL, grams INTEGER NOT NULL CHECK(grams>0), rate INTEGER NOT NULL, unit TEXT NOT NULL, base INTEGER NOT NULL, transport INTEGER NOT NULL, total INTEGER NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS transfers(id INTEGER PRIMARY KEY AUTOINCREMENT, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, grams INTEGER NOT NULL CHECK(grams>0), machine TEXT NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS production(id INTEGER PRIMARY KEY AUTOINCREMENT, transfer INTEGER NOT NULL UNIQUE REFERENCES transfers(id), day TEXT NOT NULL, shingdana INTEGER NOT NULL, fada INTEGER NOT NULL, shells INTEGER NOT NULL, soil INTEGER NOT NULL, moisture INTEGER NOT NULL, waste INTEGER NOT NULL, expense INTEGER NOT NULL, stocked TEXT, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sales(id INTEGER PRIMARY KEY AUTOINCREMENT, lot INTEGER NOT NULL REFERENCES lots(id), day TEXT NOT NULL, customer TEXT NOT NULL, product TEXT NOT NULL CHECK(product IN ('shingdana','fada')), grams INTEGER NOT NULL CHECK(grams>0), rate INTEGER NOT NULL, total INTEGER NOT NULL, actor TEXT NOT NULL, initial_paid INTEGER NOT NULL, voided TEXT, reason TEXT);
CREATE TABLE IF NOT EXISTS payments(id INTEGER PRIMARY KEY AUTOINCREMENT, day TEXT NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('purchase','sale')), ref INTEGER NOT NULL, amount INTEGER NOT NULL CHECK(amount>0), note TEXT NOT NULL, actor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY AUTOINCREMENT, stamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, actor TEXT NOT NULL, action TEXT NOT NULL, detail TEXT NOT NULL);
'''

def connect():
    c=sqlite3.connect(DB, timeout=15); c.row_factory=sqlite3.Row; c.execute('PRAGMA foreign_keys=ON'); return c

def password_hash(p,s): return hashlib.pbkdf2_hmac('sha256',p.encode(),bytes.fromhex(s),310000).hex()
def add_user(c,name,pw,role):
    if len(pw)<10: raise ValueError('Password must have at least 10 characters.')
    s=secrets.token_hex(16); c.execute('INSERT INTO users VALUES(?,?,?,?)',(name,s,password_hash(pw,s),role))
def init():
    with connect() as c:
        c.executescript(SCHEMA)
        if not c.execute('SELECT 1 FROM users').fetchone():
            print('First-time setup: create your admin password (minimum 10 characters).')
            while True:
                p=getpass.getpass('Admin password: '); p2=getpass.getpass('Confirm password: ')
                if len(p)>=10 and p==p2: break
                print('Passwords must match and contain at least 10 characters.')
            add_user(c,'admin',p,'admin')

def scalar(c,q,args=()): return c.execute(q,args).fetchone()[0] or 0
def rows(c,q,args=()): return c.execute(q,args).fetchall()
def lotno(i): return f'LOT-{i:03d}'
def inv(i): return f'SALE-{i:03d}'
def batch(i): return f'BATCH-{i:03d}'
def purchase_no(i): return f'PUR-{i:03d}'
def indian(n):
    s=f'{abs(n):.2f}'; a,b=s.split('.'); tail=a[-3:]; a=a[:-3]; parts=[]
    while a: parts.insert(0,a[-2:]); a=a[:-2]
    return ('−' if n<0 else '')+','.join(parts+[tail])+('.'+b if b!='00' else '')
def money(n): return '₹'+indian(Decimal(n)/100)
def qty(n): return f'{Decimal(n)/100000:,.5f}'.rstrip('0').rstrip('.')+' QTL'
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

def day(f):
    d=get(f,'day')
    if date.fromisoformat(d).isoformat()!=d: raise ValueError('Invalid date.')
    if d>date.today().isoformat(): raise ValueError('Transaction date cannot be in the future.')
    return d

def select_record(c,table,i):
    assert table in ('lots','purchases','transfers','production','sales')
    r=c.execute(f'SELECT * FROM {table} WHERE id=?',(i,)).fetchone()
    if not r: raise ValueError('Record not found.')
    return r

def add_payment(c,k,i,d,a,n,actor):
    r=select_record(c,'purchases' if k=='purchase' else 'sales',i)
    if k=='sale' and r['voided']: raise ValueError('This invoice is cancelled.')
    if d<r['day']: raise ValueError('Payment date cannot precede transaction date.')
    if a<=0 or a>r['total']-paid(c,k,i): raise ValueError('Payment must be positive and not greater than remaining balance.')
    c.execute('INSERT INTO payments(day,kind,ref,amount,note,actor) VALUES(?,?,?,?,?,?)',(d,k,i,a,n,actor))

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
        audit(c,a,op,purchase_no(i)+' / '+lotno(l)); return 'Purchase saved; raw stock and supplier ledger updated.'
    if op=='transfer':
        l=int(get(f,'lot')); select_record(c,'lots',l); d=day(f); g=grams(get(f,'weight')); m=required(f,'machine')
        if g<=0 or g>raw(c,l): raise ValueError('Transfer exceeds available raw stock or is zero.')
        if d<scalar(c,'SELECT MAX(day) FROM purchases WHERE lot=?',(l,)): raise ValueError('Transfer date precedes purchase.')
        i=c.execute('INSERT INTO transfers(lot,day,grams,machine,actor) VALUES(?,?,?,?,?)',(l,d,g,m,a)).lastrowid; audit(c,a,op,batch(i)); return 'Transferred to production.'
    if op=='production':
        i=int(get(f,'transfer')); t=select_record(c,'transfers',i); d=day(f)
        if d<t['day']: raise ValueError('Production date precedes transfer.')
        if scalar(c,'SELECT COUNT(*) FROM production WHERE transfer=?',(i,)): raise ValueError('This batch already has production output.')
        out=[grams(get(f,k,'0')) for k in ('shingdana','fada','shells','soil','moisture','waste')]
        if sum(out)!=t['grams']: raise ValueError('All output categories must add up exactly to the transferred weight.')
        exp=cash(get(f,'expense','0'))
        c.execute('INSERT INTO production(transfer,day,shingdana,fada,shells,soil,moisture,waste,expense,actor) VALUES(?,?,?,?,?,?,?,?,?,?)',(i,d,*out,exp,a)); audit(c,a,op,batch(i)); return 'Production saved. Transfer the finished output to stock when ready.'
    if op=='stock':
        i=int(get(f,'id')); r=select_record(c,'production',i); d=day(f)
        if r['stocked']: raise ValueError('This batch has already been stocked.')
        if d<r['day']: raise ValueError('Stock date precedes production.')
        c.execute('UPDATE production SET stocked=? WHERE id=?',(d,i)); audit(c,a,op,batch(r['transfer'])); return 'Finished goods stock updated.'
    if op=='sale':
        l=int(get(f,'lot')); select_record(c,'lots',l); p=get(f,'product'); d=day(f); customer=required(f,'customer'); g=grams(get(f,'weight')); rate=cash(get(f,'rate')); payment=cash(get(f,'payment','0'))
        if p not in PRODUCTS or g<=0 or rate<=0: raise ValueError('Select product and enter positive weight and rate.')
        if g>available(c,l,p): raise ValueError('Sale exceeds available stock for this lot and product.')
        if d<scalar(c,'SELECT MAX(p.stocked) FROM production p JOIN transfers t ON t.id=p.transfer WHERE t.lot=?',(l,)): raise ValueError('Sale date precedes latest finished-stock transfer for this lot.')
        total=amount(g,rate,'kg')
        if payment>total: raise ValueError('Payment cannot exceed invoice total.')
        i=c.execute('INSERT INTO sales(lot,day,customer,product,grams,rate,total,actor,initial_paid) VALUES(?,?,?,?,?,?,?,?,?)',(l,d,customer,p,g,rate,total,a,payment)).lastrowid
        if payment: add_payment(c,'sale',i,d,payment,'Initial payment',a)
        audit(c,a,op,inv(i)); return inv(i)+' saved; stock and customer ledger updated.'
    if op=='payment':
        k=get(f,'kind'); i=int(get(f,'ref')); d=day(f); n=required(f,'note')
        if k not in ('purchase','sale'): raise ValueError('Invalid payment type.')
        add_payment(c,k,i,d,cash(get(f,'amount')),n,a); audit(c,a,op,f'{k} #{i}'); return 'Payment recorded.'
    if op=='void':
        if role!='admin': raise ValueError('Only admin can cancel a sale.')
        i=int(get(f,'id')); s=select_record(c,'sales',i); reason=required(f,'reason')
        if s['voided']: raise ValueError('Invoice already cancelled.')
        if paid(c,'sale',i): raise ValueError('Paid invoices cannot be cancelled in this version; refund and credit-note handling is not implemented.')
        c.execute('UPDATE sales SET voided=?,reason=? WHERE id=?',(date.today().isoformat(),reason,i)); audit(c,a,op,inv(i)+': '+reason); return 'Invoice cancelled, stock restored and receivable removed. Enter replacement sale if needed.'
    if op=='user':
        if role!='admin': raise ValueError('Only admin may add staff.')
        name=required(f,'name').lower()
        if not name.isascii() or not name.replace('_','').replace('-','').isalnum(): raise ValueError('Use letters, numbers, underscore or hyphen in username.')
        add_user(c,name,get(f,'password'),'staff'); audit(c,a,op,name); return 'Staff account created.'
    raise ValueError('Unknown operation.')

CSS="""*{box-sizing:border-box}body{margin:0;background:#f3f5f0;color:#172d25;font:15px system-ui,sans-serif}a{color:inherit;text-decoration:none}aside{position:fixed;inset:0 auto 0 0;width:240px;background:#183b30;color:#eef6ee;padding:24px 14px;overflow:auto}.brand{font-size:23px;font-weight:800;padding:0 12px 26px;letter-spacing:-.7px}.brand small{display:block;color:#a7c1b3;font-size:12px;letter-spacing:0;font-weight:400;margin-top:4px}nav a{display:block;padding:11px 12px;border-radius:8px;color:#cfdfd6;margin:2px 0}nav a:hover,nav .active{background:#355b49;color:#fff}main{margin-left:240px;padding:28px 36px;max-width:1700px}header{display:flex;justify-content:space-between;align-items:center;gap:12px;margin-bottom:24px}h1{font-size:30px;letter-spacing:-1px;margin:0}h2{font-size:19px;margin:0 0 16px}h3{font-size:16px}.muted,small{color:#647869}.panel,.metric{background:#fff;border:1px solid #dce5dc;border-radius:14px;padding:20px;box-shadow:0 3px 12px #173b3008;margin-bottom:20px}.metrics{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:14px}.metric strong{display:block;font-size:25px;margin-top:9px;letter-spacing:-.6px}.metric{border-top:4px solid #48805c}form.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(195px,1fr));gap:15px;align-items:end}label{display:grid;font-size:13px;font-weight:650;gap:6px}input,select,button{font:inherit;border-radius:8px;min-height:40px;padding:9px 11px}input,select{width:100%;border:1px solid #cbd8cb;background:#fbfcfa;color:#172d25}button,.btn{background:#246247;color:white;border:0;font-weight:650;cursor:pointer;border-radius:8px;padding:10px 14px;display:inline-block}button:hover,.btn:hover{background:#173e2c}.secondary{background:#e6eee5;color:#274435}.danger{background:#a74336}.tablewrap{overflow:auto}table{width:100%;border-collapse:collapse;text-align:left;white-space:nowrap;font-size:13px}th{background:#edf3eb;color:#496452;font-weight:700;padding:12px 10px}td{border-bottom:1px solid #e6ece6;padding:12px 10px}tr:last-child td{border-bottom:0}.note{background:#eaf4e9;border-left:4px solid #438058;padding:12px 16px;border-radius:8px;margin:0 0 20px}.error{background:#fbeae6;border-color:#b34b3a}.status{font-weight:650;color:#246247}.warning{color:#a25022}.inline{display:flex;gap:8px;align-items:center}.inline input{min-width:130px}.login{max-width:440px;margin:9vh auto;padding:24px}.login main{margin:0;padding:0}.login label{margin-bottom:15px}.login button{width:100%}.actions{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:12px}.summary{background:#eaf4e9;border-radius:8px;padding:10px;align-self:stretch;color:#21492f;font-weight:650}.bar{height:10px;background:#e6eee5;border-radius:20px;overflow:hidden}.bar i{display:block;height:100%;background:#548569}.footer{font-size:12px;color:#839184;padding:20px 0}.logout{margin-top:20px}.logout button{background:#355b49;width:100%}@media(max-width:760px){aside{position:static;width:auto;padding:12px}nav{display:flex;overflow:auto;gap:4px}nav a{white-space:nowrap}.brand{padding:5px 10px}.logout{margin:8px}.logout button{width:auto}main{margin:0;padding:20px 12px}h1{font-size:24px}header{align-items:start}.metric strong{font-size:23px}}@media print{aside,.actions,form,button,header .muted{display:none}main{margin:0;padding:0}.panel{box-shadow:none}}"""
JS="""function calc(){let f=document.querySelector('[data-calc]');if(!f)return;let n=k=>Number(f.elements[k]?.value||0);if(f.dataset.calc==='purchase'){let t=n('weight')*n('rate')+n('transport');f.querySelector('.summary').textContent='Total ₹'+t.toLocaleString('en-IN',{maximumFractionDigits:2})+'  ·  Due ₹'+(t-n('payment')).toLocaleString('en-IN',{maximumFractionDigits:2});}if(f.dataset.calc==='sale'){let o=f.elements.lot.selectedOptions[0];let stock=Number(o?.dataset[f.elements.product.value]||0);let t=n('weight')*100*n('rate');f.querySelector('.summary').textContent='Available '+stock+' QTL  ·  Total ₹'+t.toLocaleString('en-IN',{maximumFractionDigits:2})+'  ·  Due ₹'+(t-n('payment')).toLocaleString('en-IN',{maximumFractionDigits:2});}if(f.dataset.calc==='production'){let o=f.elements.transfer.selectedOptions[0];let t=['shingdana','fada','shells','soil','moisture','waste'].reduce((s,k)=>s+n(k),0);f.querySelector('.summary').textContent='Input '+(o?.dataset.weight||0)+' QTL  ·  Output '+t.toFixed(5)+' QTL';}}document.addEventListener('input',calc);document.addEventListener('change',calc);document.addEventListener('DOMContentLoaded',calc);"""
NAV={'dashboard':'Dashboard / डैशबोर्ड','purchase':'Purchases / खरीद','raw':'Raw Material / कच्चा माल','production':'Production / उत्पादन','stock':'Finished Goods / तैयार माल','sales':'Sales / बिक्री','ledger':'Payments & Ledgers','reports':'Profit & Reports','admin':'Administration'}
def hidden(k,v): return f'<input type="hidden" name="{esc(k)}" value="{esc(v)}">'
def field(k,label,typ='text',value='',step='0.01',minimum='0'):
    attrs=f' step="{step}" min="{minimum}"' if typ=='number' else ''
    return f'<label>{esc(label)}<input name="{k}" type="{typ}" value="{esc(value)}"{attrs} required></label>'
def sel(k,label,options): return f'<label>{esc(label)}<select name="{k}" required>'+''.join(f'<option value="{esc(v)}" {attrs}>{esc(t)}</option>' for v,t,attrs in options)+'</select></label>'
def form(op,csrf,inner,btn,calc='',inline=False):
    return f'<form method="post" action="/action" class="{"inline" if inline else "grid"}" data-calc="{calc}">'+hidden('csrf',csrf)+hidden('op',op)+inner+f'<button type="submit">{esc(btn)}</button></form>'
def panel(title,body): return '<section class="panel"><h2>'+esc(title)+'</h2>'+body+'</section>'
def table(headers,data):
    return '<div class="tablewrap"><table><thead><tr>'+''.join('<th>'+esc(h)+'</th>' for h in headers)+'</tr></thead><tbody>'+(''.join('<tr>'+''.join('<td>'+str(v)+'</td>' for v in row)+'</tr>' for row in data) if data else f'<tr><td colspan="{len(headers)}" class="muted">No records yet.</td></tr>')+'</tbody></table></div>'
def metric(label,value): return f'<div class="metric"><span class="muted">{esc(label)}</span><strong>{esc(value)}</strong></div>'
def dt(): return field('day','Date / तारीख','date',date.today().isoformat())
def weight(label='Weight (QTL)'): return field('weight',label,'number','', '0.00001','0.00001')
def payment_field(): return field('payment','Initial payment (₹)','number','0')
def lot_options(c,filter_fn=lambda l:True):
    return [(l,lotno(l),'') for l in [r['id'] for r in rows(c,'SELECT id FROM lots ORDER BY id')] if filter_fn(l)]
def all_lots(c): return [r['id'] for r in rows(c,'SELECT id FROM lots ORDER BY id')]
def status(v): return '<span class="status">'+esc(v)+'</span>'
def due(v): return '<span class="'+('warning' if v else 'status')+'">'+money(v)+'</span>'
def purchase_rows(c): return rows(c,'SELECT * FROM purchases ORDER BY id DESC')
def sales_rows(c): return rows(c,'SELECT * FROM sales ORDER BY id DESC')
def purchase_table(c):
    return table(['Purchase','Date','Lot','Supplier','Material','Weight','Rate','Material cost','Transport','Total','Paid','Due'],[[purchase_no(r['id']),r['day'],lotno(r['lot']),esc(r['supplier']),esc(r['material']),qty(r['grams']),money(r['rate'])+'/'+r['unit'],money(r['base']),money(r['transport']),money(r['total']),money(paid(c,'purchase',r['id'])),due(r['total']-paid(c,'purchase',r['id']))] for r in purchase_rows(c)])
def stock_table(c):
    return table(['Lot','Product','Received','Sold','Available'],[[lotno(l),PRODUCTS[p],qty(produced(c,l,p)),qty(sold(c,l,p)),status(qty(available(c,l,p)))] for l in all_lots(c) for p in PRODUCTS if produced(c,l,p) or sold(c,l,p)])
def sales_table(c,user,csrf):
    data=[]
    for r in sales_rows(c):
        i=r['id']; p=paid(c,'sale',i)
        controls=f'<a class="btn secondary" href="/invoice?id={i}">Invoice</a>'
        if user['role']=='admin' and not r['voided'] and not p:
            controls+=form('void',csrf,hidden('id',i)+field('reason','Cancellation reason'),'Cancel',inline=True)
        data.append([inv(i),r['day'],esc(r['customer']),lotno(r['lot']),PRODUCTS[r['product']],qty(r['grams']),money(r['rate'])+'/kg',money(r['total']),money(r['initial_paid']),money(r['total']-r['initial_paid']),money(p),money(r['total']-p),esc('Cancelled: '+r['reason']) if r['voided'] else status('Active'),controls])
    return table(['Invoice','Date','Customer','Lot','Product','Weight','Rate','Total','Initial receipt','Initial credit','Total received','Balance*','Status','Actions'],data)+'<small>* Cancelled invoices are excluded from outstanding balances and reports.</small>'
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
        remaining=raw(c,l)+wip(c,l)+pending(c,l)+sum(available(c,l,p) for p in PRODUCTS)
        out.append((l,cost,exp,rev,remaining,rev-cost-exp))
    return out
def render(c,page,user,csrf):
    ls=all_lots(c); body=''
    if page=='dashboard':
        pur=sum(r['total'] for r in purchase_rows(c)); pay=sum(paid(c,'purchase',r['id']) for r in purchase_rows(c)); sr=[r for r in sales_rows(c) if not r['voided']]; rev=sum(r['total'] for r in sr); rec=sum(paid(c,'sale',r['id']) for r in sr)
        body='<div class="metrics">'+''.join(metric(k,v) for k,v in [('Raw stock',qty(sum(raw(c,l) for l in ls))),('In production',qty(sum(wip(c,l)+pending(c,l) for l in ls))),('Shingdana ready',qty(sum(available(c,l,'shingdana') for l in ls))),('Fada ready',qty(sum(available(c,l,'fada') for l in ls))),('Total purchases',money(pur)),('Total sales',money(rev)),('Supplier payable',money(pur-pay)),('Customer receivable',money(rev-rec))])+'</div>'
        body+=panel('Quick actions','<div class="actions"><a class="btn" href="/purchase">+ New purchase</a><a class="btn" href="/raw">Shift to production</a><a class="btn" href="/sales">+ New sale</a></div>')
        body+=panel('Finished goods by lot',stock_table(c))
    elif page=='purchase':
        options=[('new','Create new lot','')]+lot_options(c,lambda l:not scalar(c,'SELECT COUNT(*) FROM transfers WHERE lot=?',(l,)))
        body=panel('New purchase / नई खरीद',form('purchase',csrf,dt()+sel('lot','Lot number',options)+field('supplier','Supplier name / व्यक्ति का नाम')+field('material','Material','text','Groundnut / मूंगफली')+sel('unit','Weight and rate unit',[('qtl','QTL / ₹ per quintal',''),('kg','KG / ₹ per kg','')])+weight('Weight in selected unit')+field('rate','Purchase rate (₹)','number')+field('transport','Transport / other purchase cost (₹)','number','0')+payment_field()+'<div class="summary"></div>','Save purchase','purchase'))+panel('Purchase register',purchase_table(c))
    elif page=='raw':
        data=[]
        for l in ls:
            g=scalar(c,'SELECT SUM(grams) FROM purchases WHERE lot=?',(l,)); used=g-raw(c,l)
            data.append([lotno(l),qty(g),qty(used),status(qty(g-used)),f'<div class="bar"><i style="width:{100*used/g if g else 0:.1f}%"></i></div>'])
        body=panel('Shift to production / प्रोडक्शन में भेजें',form('transfer',csrf,dt()+sel('lot','Available raw lot',[(l,lotno(l)+' · '+qty(raw(c,l)),'') for l in ls if raw(c,l)>0])+weight()+field('machine','Machine / shift'),'Shift to production'))+panel('Raw material register',table(['Lot','Purchased','Shifted','Remaining','Processed share'],data))
    elif page=='production':
        ts=rows(c,'SELECT t.* FROM transfers t LEFT JOIN production p ON p.transfer=t.id WHERE p.id IS NULL ORDER BY t.id')
        opts=[(t['id'],batch(t['id'])+' · '+lotno(t['lot'])+' · '+qty(t['grams']),f'data-weight="{t["grams"]/100000}"') for t in ts]
        body=panel('Record batch output / उत्पादन एंट्री',form('production',csrf,dt()+sel('transfer','Production batch',opts)+''.join(field(k,label+' (QTL)','number','0','0.00001') for k,label in [('shingdana','Shingdana'),('fada','Fada'),('shells','Shells / छिलका'),('soil','Soil / मिट्टी'),('moisture','Moisture / नमी'),('waste','Other wastage')])+field('expense','Processing expenses (₹)','number','0')+'<div class="summary"></div>','Save output','production'))
        body+=panel('Awaiting processing',table(['Batch','Lot','Date','Input','Machine'],[[batch(t['id']),lotno(t['lot']),t['day'],qty(t['grams']),esc(t['machine'])] for t in ts]))
        data=[]
        for r in rows(c,'SELECT p.*,t.lot,t.grams,t.machine FROM production p JOIN transfers t ON t.id=p.transfer ORDER BY p.id DESC'):
            control=status('Stocked '+r['stocked']) if r['stocked'] else form('stock',csrf,hidden('id',r['id'])+dt(),'Transfer to good stock',inline=True)
            data.append([batch(r['transfer']),lotno(r['lot']),r['day'],esc(r['machine']),qty(r['grams']),*[qty(r[k]) for k in ('shingdana','fada','shells','soil','moisture','waste')],money(r['expense']),control])
        body+=panel('Production history',table(['Batch','Lot','Date','Machine','Input','Shingdana','Fada','Shells','Soil','Moisture','Waste','Expense','Status / action'],data))
    elif page=='stock':
        body='<div class="metrics">'+''.join(metric(PRODUCTS[p],qty(sum(available(c,l,p) for l in ls))) for p in PRODUCTS)+'</div>'+panel('Lot-wise finished goods register',stock_table(c))+'<a class="btn" href="/sales">Create sale</a>'
    elif page=='sales':
        opts=[(l,lotno(l)+' · Shingdana '+qty(available(c,l,'shingdana'))+' · Fada '+qty(available(c,l,'fada')),f'data-shingdana="{available(c,l,"shingdana")/100000}" data-fada="{available(c,l,"fada")/100000}"') for l in ls if any(available(c,l,p)>0 for p in PRODUCTS)]
        body=panel('New sale / नई बिक्री',form('sale',csrf,dt()+field('customer','Customer name')+sel('lot','Lot number',opts)+sel('product','Product',[(p,n,'') for p,n in PRODUCTS.items()])+weight('Sold quantity (QTL)')+field('rate','Sale rate (₹ per KG)','number')+payment_field()+'<div class="summary"></div>','Save sale','sale'))+panel('Sales history',sales_table(c,user,csrf))
    elif page=='ledger':
        for k,title in [('purchase','Supplier payments / देनदारी'),('sale','Customer receipts / लेनदारी')]:
            rs,t=ledger(c,k); opts=[(r['id'],(purchase_no(r['id']) if k=='purchase' else inv(r['id']))+' · '+r['supplier' if k=='purchase' else 'customer']+' · Due '+money(r['total']-paid(c,k,r['id'])),'') for r in rs if r['total']>paid(c,k,r['id'])]
            body+=panel(title,t+form('payment',csrf,hidden('kind',k)+dt()+sel('ref','Outstanding transaction',opts)+field('amount','Payment (₹)','number')+field('note','Payment method / reference'),'Record payment'))
        body+=panel('Payment history',table(['Date','Type','Reference','Amount','Note','Recorded by'],[[r['day'],r['kind'],purchase_no(r['ref']) if r['kind']=='purchase' else inv(r['ref']),money(r['amount']),esc(r['note']),esc(r['actor'])] for r in rows(c,'SELECT * FROM payments ORDER BY id DESC')]))
    elif page=='reports':
        rr=report_rows(c); body='<div class="note">Final lot profit is shown only after all raw, production and finished goods are cleared. Open lots show sales less total recorded lot costs (not final profit). Shells, soil, moisture and wastage are treated as non-saleable.</div>'
        body+=panel('Lot-wise profit & loss',table(['Lot','Purchase cost','Processing','Sales','Remaining / in process','Sales less costs','Final P/L'],[[lotno(l),money(cost),money(exp),money(rev),qty(rem),money(diff),money(diff) if rem==0 else 'Open lot'] for l,cost,exp,rev,rem,diff in rr]))
        body+=panel('Export registers','<div class="actions">'+''.join(f'<a class="btn secondary" href="/export?name={n}">{esc(n.title())} CSV</a>' for n in ('purchases','transfers','production','sales','payments','lots','stock','profit'))+'</div><small>CSV files use raw database units (grams and paise), except stock and profit exports which label their units. Backup the SQLite database while the application is closed.</small>')
    elif page=='admin':
        if user['role']!='admin': return panel('Access denied','Only admin can manage users.')
        body=panel('Create staff account',form('user',csrf,field('name','Username')+field('password','Password (10+ characters)','password'),'Create staff'))+panel('Users',table(['Username','Role'],[[esc(r['name']),esc(r['role'])] for r in rows(c,'SELECT name,role FROM users ORDER BY name')]))+panel('Audit history',table(['Time (UTC)','User','Action','Details'],[[r['stamp'],esc(r['actor']),esc(r['action']),esc(r['detail'])] for r in rows(c,'SELECT * FROM audit ORDER BY id DESC LIMIT 200')]))
    return body

def layout(page,body,user=None,csrf='',msg='',error=False):
    notice=('<div class="note '+('error' if error else '')+'">'+esc(msg)+'</div>') if msg else ''
    if user:
        nav=''.join(f'<a class="{"active" if p==page else ""}" href="/{p}">{esc(n)}</a>' for p,n in NAV.items() if p!='admin' or user['role']=='admin')
        content='<aside><div class="brand">Groundnut ERP<small>Processing & inventory</small></div><nav>'+nav+'</nav><form method="post" action="/logout" class="logout">'+hidden('csrf',csrf)+'<button>Sign out</button></form></aside><main><header><h1>'+esc(NAV.get(page,page))+'</h1><span class="muted">'+esc(user['name'])+' · '+esc(user['role'])+'</span></header>'+notice+body+'<div class="footer">Groundnut ERP · local SQLite database · 1 QTL = 100 KG</div></main>'
    else: content='<div class="login"><main>'+notice+body+'</main></div>'
    return '<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Groundnut ERP</title><style>'+CSS+'</style><script>'+JS+'</script></head><body>'+content+'</body></html>'

def invoice(c,i):
    r=select_record(c,'sales',i)
    return panel(inv(i),'<p><b>Sales invoice / बिक्री बिल</b></p><p>Date: '+r['day']+'<br>Customer: '+esc(r['customer'])+'<br>Lot: '+lotno(r['lot'])+'</p>'+table(['Product','Weight','Rate','Amount'],[[PRODUCTS[r['product']],qty(r['grams']),money(r['rate'])+'/kg',money(r['total'])]])+'<p>Received: '+money(paid(c,'sale',i))+'</p><p><b>Balance: '+money(r['total']-paid(c,'sale',i))+'</b></p>'+('<p class="warning">CANCELLED: '+esc(r['reason'])+'</p>' if r['voided'] else '')+'<button onclick="window.print()">Print invoice</button><p><small>Internal commercial record; no GST/tax calculation.</small></p>')

def export(c,name):
    if name in ('purchases','transfers','production','sales','payments','lots'):
        cur=c.execute(f'SELECT * FROM {name} ORDER BY id'); heads=[d[0] for d in cur.description]; data=cur.fetchall()
    elif name=='stock':
        heads=['lot','raw_qtl','in_production_qtl','pending_stock_qtl','shingdana_qtl','fada_qtl']; data=[[lotno(l),raw(c,l)/100000,wip(c,l)/100000,pending(c,l)/100000,available(c,l,'shingdana')/100000,available(c,l,'fada')/100000] for l in all_lots(c)]
    elif name=='profit':
        heads=['lot','purchase_rupees','processing_rupees','sales_rupees','remaining_qtl','sales_less_cost_rupees','final_profit_rupees']; data=[[lotno(l),cost/100,exp/100,rev/100,rem/100000,diff/100,diff/100 if not rem else 'Open'] for l,cost,exp,rev,rem,diff in report_rows(c)]
    else: raise ValueError('Unknown export.')
    def safe(v):
        # Protect text cells from spreadsheet formula injection.
        return "'"+v if isinstance(v,str) and v.lstrip().startswith(('=','+','-','@','\t','\r')) else v
    s=io.StringIO(); w=csv.writer(s); w.writerow(heads); w.writerows([safe(v) for v in r] for r in data); return s.getvalue().encode('utf-8-sig')

class Handler(BaseHTTPRequestHandler):
    def output(self,body,status=200,ctype='text/html; charset=utf-8',extra=()):
        if isinstance(body,str): body=body.encode('utf-8')
        self.send_response(status); self.send_header('Content-Type',ctype); self.send_header('Content-Length',str(len(body))); self.send_header('Cache-Control','no-store'); self.send_header('X-Content-Type-Options','nosniff'); self.send_header('X-Frame-Options','DENY'); self.send_header('Referrer-Policy','same-origin')
        for k,v in extra: self.send_header(k,v)
        self.end_headers(); self.wfile.write(body)
    def redirect(self,path,extra=()): self.output('',303,extra=[('Location',path),*extra])
    def session(self):
        try:
            ck=cookies.SimpleCookie(self.headers.get('Cookie','')); token=ck['erp'].value
            s=SESSIONS.get(token)
            if s and s['expires']>time.time(): return token,s
        except (KeyError,cookies.CookieError): pass
        return None,None
    def login(self,msg='',error=False):
        # Random pre-login CSRF cookie/token pair, verified against submitted token.
        try:
            existing=cookies.SimpleCookie(self.headers.get('Cookie','')).get('login_csrf')
            value=existing.value if existing else ''
        except cookies.CookieError:
            value=''
        # Keep an existing valid token, so refreshes and other tabs do not
        # invalidate a login form. Tokens remain random and cookie-bound.
        token=value if len(value)==43 and all(ch.isascii() and (ch.isalnum() or ch in '-_') for ch in value) else secrets.token_urlsafe(32)
        body=panel('Groundnut ERP', '<p class="muted">Sign in to your business workspace.</p><form method="post" action="/login">'+hidden('csrf',token)+field('name','Username')+field('password','Password','password')+'<button>Sign in</button></form>')
        self.output(layout('Login',body,msg=msg,error=error),extra=[('Set-Cookie',f'login_csrf={token}; HttpOnly; SameSite=Strict; Path=/')])
    def do_GET(self):
        u=urlsplit(self.path); page=u.path.strip('/') or 'dashboard'; q=parse_qs(u.query); _,s=self.session()
        if page=='favicon.ico': return self.output('',204)
        if page not in NAV and page not in ('invoice','export','login'):
            return self.output('Not found',404)
        if not s: return self.login()
        if page=='login': return self.redirect('/dashboard')
        try:
            with connect() as c:
                if page=='export':
                    name=get(q,'name'); return self.output(export(c,name),ctype='text/csv; charset=utf-8',extra=[('Content-Disposition',f'attachment; filename="{name}.csv"')])
                if page=='invoice': return self.output(layout('Invoice',invoice(c,int(get(q,'id'))),s,s['csrf']))
                if page not in NAV: return self.output('Not found',404)
                self.output(layout(page,render(c,page,s,s['csrf']),s,s['csrf'],get(q,'msg'),get(q,'error')=='1'))
        except (ValueError,sqlite3.Error) as e: self.output(layout('dashboard',panel('Error',esc(e)),s,s['csrf']),400)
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
            dest={'purchase':'purchase','transfer':'raw','production':'production','stock':'production','sale':'sales','void':'sales','payment':'ledger','user':'admin'}.get(get(f,'op'),'dashboard')
            try:
                with connect() as c:
                    c.execute('BEGIN IMMEDIATE'); msg=action(c,f,s)
                return self.redirect('/'+dest+'?'+urlencode({'msg':msg}))
            except (ValueError,sqlite3.IntegrityError,OverflowError) as e:
                return self.redirect('/'+dest+'?'+urlencode({'msg':str(e),'error':'1'}))
        except (ValueError,UnicodeError,cookies.CookieError): return self.output('Invalid request',400)

if __name__=='__main__':
    init()
    print(f'Groundnut ERP running at http://127.0.0.1:{PORT}')
    print('Database:', DB)
    print('Press Ctrl+C to stop. Keep this terminal open.')
    try: ThreadingHTTPServer(('0.0.0.0', PORT), Handler).serve_forever()
    except KeyboardInterrupt: print('\nStopped.')
