import json, os, sys
sys.path.insert(0,'/app')
os.chdir('/app')
out={}
try:
    from nado_protocol.client import create_nado_client, NadoClientMode

    try:
        ctx = create_nado_client(NadoClientMode.MAINNET)
    except TypeError:
        ctx = create_nado_client()
    out['client']='ok'

    try:
        prods = ctx.market.get_all_engine_markets()
        out['markets_type']=str(type(prods))

        syms = ctx.market.get_all_product_symbols()
        out['symbols']=str(syms)[:2000]
    except Exception as e:
        out['markets_err']=repr(e)[:300]
except Exception as e:
    out['client_err']=repr(e)[:400]
print(json.dumps(out, default=str)[:4000])
