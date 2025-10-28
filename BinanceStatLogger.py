import ccxt
import time
import schedule
from flask import Flask, jsonify, request, Response
from flask_cors import CORS

from collections import OrderedDict
import ast

import os
import shutil
import requests
import hashlib
import hmac
import json

import traceback

import numpy as np
import pandas as pd
from datetime import datetime, timedelta

# Initialize Flask app
app = Flask(__name__)
CORS(app)  # Enable CORS for all routes

HOST_IP_ADDRESS = '0.0.0.0'
HOST_PORT = None

WORKSPACE = None  #  rf"./stats/Binance/"
STATUS_CSV_FILE = None  #  WORKSPACE + rf"/account_status.csv"
EVENTS_FOLDER = None  # WORKSPACE + rf"/events"
SUB_TRANSFERS_FILE = None  # EVENTS_FOLDER + rf"/sub_transfers.csv"
ARCHIVE_FOLDER = None  # WORKSPACE + rf"/Archive/"

# Binance API credentials (replace with your own)
API_EMAIL = None 
API_KEY = None
API_SECRET = None

USE_ISOLATED_MARGIN = True
MONEY_NAME = 'FDUSD'
COIN_NAME = 'BTC'
LOAN_NAME = 'USDC'

API_Key_map = dict()
binance = ccxt.binance()  # Instance without a key; valid for price checks but no account info

# List to store account status
account_status_list = []
last_account_status = None
last_account_status_detail = None

sub_accounts_details = dict()

order_count_last_id = dict()

ACCOUNT_NAME = 'UNDEFINED'
def read_json_config(file_path):
    global ACCOUNT_NAME, HOST_PORT, WORKSPACE, STATUS_CSV_FILE, EVENTS_FOLDER, SUB_TRANSFERS_FILE, ARCHIVE_FOLDER
    global API_EMAIL, API_KEY, API_SECRET, API_Key_Secret_List, API_Key_map, binance, USE_ISOLATED_MARGIN
    # Open and read the JSON file
    with open(file_path, 'r') as file:
        data_dict = json.load(file)
    ACCOUNT_NAME = data_dict['name']
    WORKSPACE = data_dict['workspace']
    STATUS_CSV_FILE = WORKSPACE + rf"/account_status.csv"
    EVENTS_FOLDER = WORKSPACE + rf"/events"
    SUB_TRANSFERS_FILE = EVENTS_FOLDER + rf"/sub_transfers.csv"
    ARCHIVE_FOLDER = WORKSPACE + rf"/Archive/"

    HOST_PORT = data_dict['host_port']
    try:
        main_account = data_dict['main_key_secret_pair']
        API_EMAIL = main_account['email']
        API_KEY = main_account['key']
        API_SECRET = main_account['secret']

        # Initialize Binance client
        binance = ccxt.binance({
            'email': API_EMAIL,
            'apiKey': API_KEY,
            'secret': API_SECRET,
        })
    except:
        print("The main key-secret is not available.")
    API_Key_Secret_List = data_dict['key_secret_pairs']
    
    for a in API_Key_Secret_List:
        API_Key_map[a['email']] = a

    if 'USE_ISOLATED_MARGIN' in data_dict:
        use_iso = data_dict['USE_ISOLATED_MARGIN']
        use_iso = use_iso.lower()
        if (use_iso == 'false'):
            USE_ISOLATED_MARGIN = False
        elif (use_iso == 'true'):
            USE_ISOLATED_MARGIN = True
        else:
            pass  # USE DEFAULT True
      
def get_ticker_price(ticker, timestamp_ms=None):
    ret_price = None
    if timestamp_ms is None:
        ticker_price = binance.fetch_ticker(ticker)
        ret_price = ticker_price['last']
    else:
        ohlcv_data = binance.fetch_ohlcv(ticker, timeframe='1m', since=timestamp_ms, limit=1)
        if ohlcv_data:
            ohlcv = ohlcv_data[0]
            timestamp, open_price, high_price, low_price, close_price, volume = ohlcv
            ret_price = (open_price + close_price) / 2.0
        else:
            print("No data found for the specified timestamp.")
    return ret_price

def get_asset_eur_conversion(asset, timestamp_ms=None):
    if asset == 'EUR':
        return 1.0
    else:
        ticker = f'{asset}/EUR'
        try:
            return get_ticker_price(ticker, timestamp_ms)
            # ticker_price = binance.fetch_ticker(ticker)
            # return ticker_price['last']
        except ccxt.BaseError as e:
            ticker = f'EUR/{asset}'
            try:
                return 1.0 / get_ticker_price(ticker, timestamp_ms)
                # ticker_price = binance.fetch_ticker(ticker)
                # return 1.0 / ticker_price['last']
            except ccxt.BaseError as ee:
                ticker = f'BTC/{asset}'
                try:
                    return get_ticker_price('BTC/EUR', timestamp_ms) / get_ticker_price(ticker, timestamp_ms)
                    # btc_ass_ticker_price = binance.fetch_ticker(ticker)
                    # btc_eur_ticker_price = binance.fetch_ticker('BTC/EUR')
                    # return btc_eur_ticker_price['last'] / btc_ass_ticker_price['last']
                except ccxt.BaseError as eee:
                    print(f"Error fetching ticker after many tries:: {eee}")
    return 0

def get_total_in_euro(spot_assets):
    # Calculate total EUR value of the spot account
    total_spot_eur_value = 0.0
    for asset, amount in spot_assets.items():
        if amount > 0:
            ass_eur_conversion = get_asset_eur_conversion(asset)
            total_spot_eur_value += amount * ass_eur_conversion

    return total_spot_eur_value

def create_signature(query_string, secret):
    return hmac.new(secret.encode('utf-8'), query_string.encode('utf-8'), hashlib.sha256).hexdigest()

def fetch_sub_account_list():
    url = "https://api.binance.com/sapi/v1/sub-account/list"
    timestamp = int(time.time() * 1000)
    query_string = f"timestamp={timestamp}"
    signature = create_signature(query_string, API_SECRET)
    headers = {
        'X-MBX-APIKEY': API_KEY
    }
    response = requests.get(f"{url}?{query_string}&signature={signature}", headers=headers)
    return response.json()

def fetch_sub_account_margin_account(email):
    # url = "https://api.binance.com/sapi/v1/sub-account/margin/account"
    if USE_ISOLATED_MARGIN:
        url = "https://api.binance.com/sapi/v1/margin/isolated/account"
    else:
        url = "https://api.binance.com/sapi/v1/margin/account"
    key_dict = API_Key_map[email]
    timestamp = int(time.time() * 1000)
    query_string = f"timestamp={timestamp}"
    # query_string = f"email={email}&timestamp={timestamp}"
    signature = create_signature(query_string, key_dict['secret'])
    headers = {
        'X-MBX-APIKEY': key_dict['key']
    }
    response = requests.get(f"{url}?{query_string}&signature={signature}", headers=headers)
    return response.json()

def fetch_isolated_margin_trades(email, symbol):
    global order_count_last_id
    # url = "https://api.binance.com/sapi/v1/sub-account/margin/account"
    url = "https://api.binance.com/sapi/v1/margin/myTrades"
    key_dict = API_Key_map[email]
    timestamp = int(time.time() * 1000)
    if USE_ISOLATED_MARGIN:
        query_string = f"timestamp={timestamp}&isIsolated=TRUE&symbol={symbol}&limit=1000"
    else:
        query_string = f"timestamp={timestamp}&isIsolated=FALSE&symbol={symbol}&limit=1000"
    if email not in order_count_last_id.keys():
        order_count_last_id[email] = dict()
    if symbol in order_count_last_id[email].keys():
        query_string += f"&fromId={order_count_last_id[email][symbol]}"
    else:
        query_string += f"&startTime={int(datetime.now().timestamp()*1000) - (60*60*1000)}"

    # query_string = f"email={email}&timestamp={timestamp}"
    signature = create_signature(query_string, key_dict['secret'])
    headers = {
        'X-MBX-APIKEY': key_dict['key']
    }
    response = requests.get(f"{url}?{query_string}&signature={signature}", headers=headers)
    ret = response.json()
    if len(ret) > 0:
        order_count_last_id[email][symbol] = ret[-1]['id']
    return ret


def fetch_sub_account_data(sub_accounts):
    global sub_accounts_details
    sub_account_margin_assets = dict()
    sub_account_isolated_net_splits = dict()
    sub_account_isolated_order_qty_splits = dict()
    total_sub_net_btc = 0
    total_sub_liability_btc = 0
    timestamp = int(time.time())

    btc_ticker_price = binance.fetch_ticker('BTC/EUR')
    btc_eur_price = btc_ticker_price['last'] 
        
    for sub_account in sub_accounts['subAccounts']:
        email = sub_account['email']
        keymap = API_Key_map[email]
        sub_name = keymap['name']
        if sub_name not in sub_accounts_details:
            sub_accounts_details[sub_name] = dict()
        margin_account = fetch_sub_account_margin_account(email)
        # sub_account_margin_assets[email] = margin_account
        sub_account_margin_assets[sub_name] = dict(
            totalLiabilityOfBtc = float(margin_account['totalLiabilityOfBtc']),
            totalNetAssetOfBtc = float(margin_account['totalNetAssetOfBtc'])
        )
        total_sub_liability_btc += float(margin_account['totalLiabilityOfBtc'])
        total_sub_net_btc += float(margin_account['totalNetAssetOfBtc'])

        sub_account_margin_assets[sub_name]['assets'] = dict()

        if USE_ISOLATED_MARGIN:
            assets = margin_account['assets']
        else:
            btc_base_price = get_ticker_price('BTC' + COIN_NAME) if (COIN_NAME.upper() != 'BTC') else 1.0
            btc_quote_price = get_ticker_price('BTC' + MONEY_NAME) if (MONEY_NAME.upper() != 'BTC') else 1.0
            user_assets = margin_account['userAssets']
            base_asset = [x for x in user_assets if x['asset'] == COIN_NAME][0]
            quote_asset = [x for x in user_assets if x['asset'] == MONEY_NAME][0]
            assets = {'baseAsset': base_asset, 'quoteAsset': quote_asset, 'symbol': COIN_NAME+MONEY_NAME, 'indexPrice': btc_quote_price / btc_base_price}
            assets['baseAsset']['netAssetOfBtc'] = float(assets['baseAsset']['netAsset']) / btc_base_price
            assets['baseAsset']['totalAsset'] = float(assets['baseAsset']['free']) + float(assets['baseAsset']['locked'])
            assets['quoteAsset']['netAssetOfBtc'] = float(assets['quoteAsset']['netAsset']) / btc_quote_price 
            assets['quoteAsset']['totalAsset'] = float(assets['quoteAsset']['free']) + float(assets['quoteAsset']['locked'])
            assets = [assets, ]

        for ass in assets:
            base_net_in_btc = float(ass['baseAsset']['netAssetOfBtc'])
            quote_net_in_btc = float(ass['quoteAsset']['netAssetOfBtc'])
            base_net = float(ass['baseAsset']['netAsset'])
            quote_net = float(ass['quoteAsset']['netAsset'])
            base_total = float(ass['baseAsset']['totalAsset'])
            quote_total = float(ass['quoteAsset']['totalAsset'])
            if base_total == 0 and quote_total == 0:
                continue

            base_btc_price = 1
            if base_net != 0:
                base_btc_price = base_net_in_btc / base_net
            else:
                base_btc_price = 1
                if ass['baseAsset']['asset'] != 'BTC':
                    try:
                        ticker_price = binance.fetch_ticker(f"{ass['baseAsset']['asset']}/BTC")
                        base_btc_price = btc_ticker_price['last'] 
                    except:
                        try: 
                            ticker_price = binance.fetch_ticker(f"BTC/{ass['baseAsset']['asset']}")
                            base_btc_price = 1.0 / btc_ticker_price['last'] 
                        except:
                            print(f"Could not translate value from {ass['baseAsset']['asset']}")

            base_total_in_btc = base_total * base_btc_price


            quote_total_in_btc = 0
            if quote_total != 0:
                if quote_net != 0:
                    quote_total_in_btc = quote_total * quote_net_in_btc / quote_net
                else:
                    quote_btc_price = 1
                    if ass['quoteAsset']['asset'] != 'BTC':
                        try:
                            ticker_price = binance.fetch_ticker(f"{ass['quoteAsset']['asset']}/BTC")
                            quote_btc_price = btc_ticker_price['last'] 
                        except:
                            try: 
                                ticker_price = binance.fetch_ticker(f"BTC/{ass['quoteAsset']['asset']}")
                                quote_btc_price = 1.0 / btc_ticker_price['last'] 
                            except:
                                print(f"Could not translate value from {ass['quoteAsset']['asset']}")
                    quote_total_in_btc = quote_total * quote_btc_price

            net_in_eur = (base_net_in_btc + quote_net_in_btc) * btc_eur_price
            total_in_eur = (base_total_in_btc + quote_total_in_btc) * btc_eur_price
            symbol = ass['symbol']
            new_orders = fetch_isolated_margin_trades(email, symbol)
            ndf = pd.DataFrame(new_orders)
            if 'qty' in ndf.columns:
                qty = ndf['qty'].astype(float).sum()
            else:
                qty = 0
            order_qty_in_eur = qty * base_btc_price * btc_eur_price
            new_record = dict(timestamp=timestamp, net_eur=net_in_eur, total_eur=total_in_eur, debt_in_eur=(total_in_eur - net_in_eur), order_qty_in_eur=order_qty_in_eur)
            sub_account_margin_assets[keymap['name']]['assets'][symbol] = new_record
            if symbol not in sub_accounts_details[sub_name]:
                sub_accounts_details[sub_name][symbol] = []
            sub_accounts_details[sub_name][symbol].append(new_record)
            if symbol not in sub_account_isolated_net_splits:
                sub_account_isolated_net_splits[symbol] = 0
            sub_account_isolated_net_splits[symbol] += net_in_eur
            if symbol not in sub_account_isolated_order_qty_splits:
                sub_account_isolated_order_qty_splits[symbol] = 0
            sub_account_isolated_order_qty_splits[symbol] += order_qty_in_eur

    total_sub_liability_eur = total_sub_liability_btc * btc_eur_price
    total_sub_net_eur = total_sub_net_btc * btc_eur_price

    return total_sub_net_eur, total_sub_liability_eur, sub_account_margin_assets, sub_account_isolated_net_splits, sub_account_isolated_order_qty_splits


def fetch_account_status():
    global account_status_list, last_account_status, last_account_status_detail
    account_status_details = None
    account_status = None

    try:
        # Fetch spot account balance
        if API_EMAIL is not None:
            spot_balance = binance.fetch_balance({'type': 'spot'})
            spot_assets = spot_balance['total']
            spot_assets = {k:v for k,v in spot_assets.items() if v > 0}
            total_spot_eur_value = get_total_in_euro(spot_assets)
            # Fetch isolated margin account balance
            isolated_margin_balance = binance.sapi_get_margin_isolated_account()
            isolated_margin_assets = isolated_margin_balance['assets']
            # Fetch sub-account list
            sub_accounts = fetch_sub_account_list()
        else:
            spot_assets = None
            total_spot_eur_value = 0
            sub_accounts = {'subAccounts': API_Key_Secret_List}

        timestamp = int(time.time())

        total_sub_net_eur, total_sub_liability_eur, sub_account_margin_assets, sub_account_isolated_net_splits, sub_account_isolated_order_qty_splits = fetch_sub_account_data(sub_accounts)

        account_status_details = {
            'timestamp': timestamp,
            'total_spot_eur_value': total_spot_eur_value,
            'total_sub_liability_eur': total_sub_liability_eur,
            'total_sub_net_eur': total_sub_net_eur,
            'sub_account_isolated_net_splits': sub_account_isolated_net_splits,
            'sub_account_isolated_order_qty_splits': sub_account_isolated_order_qty_splits,
            'spot_assets': spot_assets,
            # 'isolated_margin_assets': isolated_margin_assets,
            'sub_account_margin_assets': sub_account_margin_assets
        }

        account_status = {
            'timestamp': timestamp,
            'total_spot_eur_value': total_spot_eur_value,
            'total_sub_liability_eur': total_sub_liability_eur,
            'total_sub_net_eur': total_sub_net_eur,
            'sub_account_isolated_net_splits': sub_account_isolated_net_splits,
            'sub_account_isolated_order_qty_splits': sub_account_isolated_order_qty_splits
        }

        account_status_list.append(account_status)
        last_account_status = account_status
        last_account_status_detail = account_status_details.copy()
        last_month_timestamp = timestamp - (60*60*24*30)
        last_mon_qty = [x['sub_account_isolated_order_qty_splits'] for x in account_status_list if (x['timestamp'] > last_month_timestamp)]
        last_mon_qty_df = pd.DataFrame(last_mon_qty)
        last_mon_qty_sum = last_mon_qty_df.sum().to_dict()
        last_mon_qty_sum['total'] = last_mon_qty_df.sum().sum()
        last_mon_qty_sum = { k : v/1e6 for k,v in last_mon_qty_sum.items()}

        if sub_transfers_assets_daily is not None:
            if sub_transfers_assets_daily.shape[0] > 0:
                last_mon_transfers = sub_transfers_assets_daily[(sub_transfers_assets_daily['createTimeStamp'] > last_month_timestamp)]
                last_mon_transfers_net_val = last_mon_transfers.groupby('asset')['amount_eur'].sum()
                last_mon_transfers_net_eur_total_val = last_mon_transfers['amount_eur'].sum()
            else:
                last_mon_transfers_net_val = pd.Series()

            last_mon_net = [x['sub_account_isolated_net_splits'] for x in account_status_list if (x['timestamp'] > last_month_timestamp)]
            first_net_val = last_mon_net[0]
            last_net_val = last_mon_net[-1]
            last_mon_gain = dict()
            asset_symbol_dict = dict()
            for kk in last_mon_transfers_net_val.index:
                asset_symbol_dict[kk] = []
                if kk in first_net_val.keys():
                    pass
                else:
                    for k in first_net_val.keys():
                        if k.startswith(kk) or k.endswith(kk):
                            asset_symbol_dict[kk].append(k)

            for k in asset_symbol_dict.keys():
                if len(asset_symbol_dict[k]) > 1:
                    print(f"MORE THAN ONE PAIR MATCHES THE SYMBOL {k} IN  TRANSFERS. exactly {len(asset_symbol_dict[k])}. Assuming they all share the value.")

            total_incoming_val = 0
            for k in first_net_val.keys():
                initial_val = first_net_val[k]
                final_val = last_net_val[k]
                incoming_val = 0
                for kk in asset_symbol_dict.keys():
                    if k in asset_symbol_dict[kk]:
                        incoming_val += last_mon_transfers_net_val[kk] / len(asset_symbol_dict[kk])
                last_mon_gain[k] = 100 * (((final_val - incoming_val - initial_val) / initial_val))
                total_incoming_val += incoming_val

            first_net_total = np.sum([x for x in first_net_val.values()])
            last_net_total = np.sum([x for x in last_net_val.values()])
            # last_mon_gain['total'] = 100 * (((last_net_total - last_mon_transfers_net_eur_total_val - first_net_total) / first_net_total))
            last_mon_gain['total'] = 100 * (((last_net_total - total_incoming_val - first_net_total) / first_net_total))

            last_account_status_detail['qty30d_eur'] = last_mon_qty_sum
            last_account_status_detail['gain30d_eur'] = last_mon_gain
            # account_status_details_list.append(account_status_details)
            print(f"Last Month Transfers (All Types): \n{last_mon_transfers}")
            print(f"Fetched account status: {account_status}")
            # print(f"Fetched account details: {last_account_status_detail}")
        else:
            last_account_status_detail['qty30d_eur'] = last_mon_qty_sum
            last_account_status_detail['gain30d_eur'] = 0
            # account_status_details_list.append(account_status_details)
            print(f"Fetched account status: {account_status}")

    except Exception as e:
        print(f"Error fetching account status: {e}")

    return account_status

sub_transfers_df = None
sub_transfers_daily = None
sub_transfers_assets_daily = None
sub_transfers_df_mod_time = None
sub_transfers_file_busy = False
def update_sub_transfers_df():
    global sub_transfers_df, sub_transfers_assets_daily, sub_transfers_daily, sub_transfers_df_mod_time, sub_transfers_file_busy
    if API_EMAIL is None:
        return

    print(f"Updating sub-transfers from file: {SUB_TRANSFERS_FILE}")
    # Returns false if the file is busy and could not be read yet
    while sub_transfers_file_busy:
        return False
    sub_transfers_file_busy = True
    try:
        new_mod_time = os.path.getmtime(SUB_TRANSFERS_FILE)
    except:
        print(f"{SUB_TRANSFERS_FILE} cannot be accessed! Assuming it does not exist!")
        new_mod_time = datetime.now().timestamp()

    if (sub_transfers_df_mod_time is None) or (new_mod_time > sub_transfers_df_mod_time):
        print("Updating Sub-Transfers data")
        sub_transfers_df_mod_time = new_mod_time
        try:
            sub_transfers_df = pd.read_csv(SUB_TRANSFERS_FILE,  dtype={'tranId': str, 'createTimeStamp': np.int64, 'amount': np.float32, 'amount_eur': np.float32}, index_col='index')
            tday = (sub_transfers_df['createTimeStamp'] / (60*60*24)).astype(np.int64)
            direction_multiplier = (sub_transfers_df['fromEmail'] == API_EMAIL) * 1 - (sub_transfers_df['toEmail'] == API_EMAIL) * 1
            sub_df_copy = sub_transfers_df[['asset', 'amount', 'amount_eur']].copy()
            sub_df_copy['amount_eur'] *= direction_multiplier
            sub_df_copy['amount'] *= direction_multiplier
            sub_transfers_assets_daily = sub_df_copy.groupby([tday, 'asset', direction_multiplier])[['amount', 'amount_eur']].sum()
            sub_transfers_assets_daily.reset_index(drop=False, inplace=True)
            sub_transfers_assets_daily['createTimeStamp'] *= (60*60*24)
            sub_transfers_assets_daily['datetime'] = sub_transfers_assets_daily['createTimeStamp'].apply(lambda x: datetime.fromtimestamp(x).strftime('%Y-%m-%d'))
            sub_transfers_assets_daily = sub_transfers_assets_daily[['createTimeStamp', 'asset', 'amount', 'amount_eur', 'datetime']]
            sub_transfers_daily = sub_transfers_assets_daily.groupby('createTimeStamp')[['amount_eur']].sum()
            sub_transfers_daily.reset_index(drop=False, inplace=True)
            sub_transfers_daily['datetime'] = sub_transfers_daily['createTimeStamp'].apply(lambda x: datetime.fromtimestamp(x).strftime('%Y-%m-%d'))

        except:
            print("Issues with calculating daily Sub-Transfers")
    sub_transfers_file_busy = False
    return True

def fetch_sub_transfers():
    global sub_transfers_df, sub_transfers_df_mod_time, sub_transfers_file_busy

    if API_EMAIL is None:
        return

    try:
        n_waits = 0
        while not update_sub_transfers_df():
            n_waits += 1
            if n_waits > 10:
                print("Waited for than 10 seconds for the SUB-Transfers file to be released. Assuming a flag mistake. Clearing the flag.")
                sub_transfers_file_busy = False
            time.sleep(1)
        while sub_transfers_file_busy:
            time.sleep(0.3)
        sub_transfers_file_busy = True
        now_ts = datetime.now().timestamp()

        sub_emails = [x['email'] for x in API_Key_Secret_List]
        if sub_transfers_df is None:
            print("Fetching 8 WEEKS of Sub-Transfers ... ", end='\t')
            new_transfers_0 = []
            for week_num in range(8, -1, -1):
                params = { 'fromEmail': API_EMAIL, 'startTime': int((now_ts - timedelta(days=7*week_num+7).total_seconds())*1000), 'endTime': int((now_ts - timedelta(days=7*week_num).total_seconds())*1000) - 1}
                new_transfers_0.append(pd.DataFrame(binance.sapi_get_sub_account_universaltransfer(params)['result']))
                for email in sub_emails:
                    params = { 'fromEmail': email, 'startTime': int((now_ts - timedelta(days=7*week_num+7).total_seconds())*1000), 'endTime': int((now_ts - timedelta(days=7*week_num).total_seconds())*1000) - 1}
                    new_transfers_0.append(pd.DataFrame(binance.sapi_get_sub_account_universaltransfer(params)['result']))
            # params = {'fromEmail': API_EMAIL, 'startTime': int((now_ts - timedelta(days=7).total_seconds())*1000), 'endTime': int((now_ts - timedelta(days=0).total_seconds())*1000)}
            # new_transfers_0.append(pd.DataFrame(binance.sapi_get_sub_account_universaltransfer(params)['result']))
            # for email in sub_emails:
            #     params = {'fromEmail': email, 'startTime': int((now_ts - timedelta(days=7).total_seconds())*1000), 'endTime': int((now_ts - timedelta(days=0).total_seconds())*1000)}
            #    new_transfers_0.append(pd.DataFrame(binance.sapi_get_sub_account_universaltransfer(params)['result']))
            new_transfers = pd.concat(new_transfers_0)
            print('Done!')
        else:
            latest_sub_transfer_time = sub_transfers_df['createTimeStamp'].max()
            print(f"Fetching the recent Sub-Transfers from timestamp {latest_sub_transfer_time} ... ", end='\t')
            new_transfers_0 = []
            while now_ts - latest_sub_transfer_time > (7*24*2600): 
                params = {'fromEmail': API_EMAIL, 'startTime': int(latest_sub_transfer_time * 1000)+1, 'endTime': int((latest_sub_transfer_time + 7*24*3600) * 1000)}
                new_transfers_0.append(pd.DataFrame(binance.sapi_get_sub_account_universaltransfer(params)['result']))
                for email in sub_emails:
                    params = {'fromEmail': email, 'startTime': int(latest_sub_transfer_time * 1000)+1, 'endTime': int((latest_sub_transfer_time + 7*24*3600) * 1000)}
                    new_transfers_0.append(pd.DataFrame(binance.sapi_get_sub_account_universaltransfer(params)['result']))
                latest_sub_transfer_time += 7*24*3600

            params = {'fromEmail': API_EMAIL, 'startTime': int(latest_sub_transfer_time * 1000)+1}
            new_transfers_0.append(pd.DataFrame(binance.sapi_get_sub_account_universaltransfer(params)['result']))
            for email in sub_emails:
                params = {'fromEmail': email, 'startTime': int(latest_sub_transfer_time * 1000)+1}
                new_transfers_0.append(pd.DataFrame(binance.sapi_get_sub_account_universaltransfer(params)['result']))
            new_transfers = pd.concat(new_transfers_0)
            print(f"Sub_transfers: ")
            print(new_transfers)
            print('Done!')
    
        print(f"Merging Sub-Transfers with the old ones for {new_transfers.shape[0]} cases ...")
        if new_transfers is not None and new_transfers.shape[0] > 0:
            new_transfers = new_transfers.astype({'createTimeStamp': np.int64, 'amount': np.float64})
            amount_eur = new_transfers['amount'] * 0
            for asset in new_transfers['asset'].unique():
                ass_eur_conversion = get_asset_eur_conversion(asset)
                mask = (new_transfers['asset'] == asset)
                amount_eur.loc[mask] = new_transfers['amount'].loc[mask] * ass_eur_conversion
            new_transfers['amount_eur'] = amount_eur

            new_transfers['createTimeStamp'] = new_transfers['createTimeStamp'].astype(np.int64) / 1000
            new_transfers.index.name = 'index'
            if sub_transfers_df is not None:
                sub_transfers_df = pd.concat([sub_transfers_df, new_transfers])
            else:
                sub_transfers_df = new_transfers
            # NOTE: There WILL be duplicates, since I am getting new ones based on the timestamp of the last order in the list, 
            # which might be from a different sub-account. It will not miss orders though since if an order is received, 
            # its time window is covered in the last requests.
            if (sub_transfers_df['tranId'].duplicated().sum() != 0):
                print("DUPLICATES existed in sub_transfers_df: ")
                print(sub_transfers_df.loc[sub_transfers_df.duplicated()])
                print("It is removed. (Note: It is normal behavior, since we requested all after the last timestamp, which might be from a different sub-account.)")
                sub_transfers_df = sub_transfers_df.drop_duplicates(['tranId'])

            sub_transfers_df.reset_index(drop=True, inplace=True)
            sub_transfers_df.sort_values('createTimeStamp', inplace=True)
            sub_transfers_df.index.name = 'index'
            sub_transfers_df.to_csv(SUB_TRANSFERS_FILE)
            print(f"Saved SUB-Transfers to {SUB_TRANSFERS_FILE}")

        sub_transfers_file_busy = False
        update_sub_transfers_df()

        print('done')
    except Exception as e:
        print("ERROR IN fetch_sub_transfer. Skipping it for this hour. ")
        print(f"Error: {str(e)}")
        print(traceback.format_exc())
    
# Query Universal Transfers: /sapi/v1/sub-account/universalTransfer
# 30-days statistics in BTC: /sapi/v1/sub-account/transaction-statistics

old_df = None
save_is_running = False
archive_is_running = False
def save_account_status():
    global old_df, save_is_running, archive_is_running
    while (archive_is_running):
        time.sleep(0.1)
    save_is_running = True
    df = pd.DataFrame.from_dict(account_status_list)
    df = df.set_index('timestamp', drop=True)
    if old_df is not None:
        df = pd.concat([old_df, df])
    df.to_csv(STATUS_CSV_FILE)
    save_is_running = False


def init_load():
    global account_status_list, last_account_status, last_account_status_detail, old_df
    try:
        old_df_full = pd.read_csv(STATUS_CSV_FILE, index_col='timestamp')
        old_df1 = old_df_full[~old_df_full['sub_account_isolated_net_splits'].isna()]
        old_df1 = old_df1[['total_spot_eur_value', 'total_sub_liability_eur', 'total_sub_net_eur', 'sub_account_isolated_net_splits', 'sub_account_isolated_order_qty_splits']]
        old_df1['sub_account_isolated_net_splits'] = old_df1['sub_account_isolated_net_splits'].apply(ast.literal_eval)
        old_df1['sub_account_isolated_order_qty_splits'] = old_df1['sub_account_isolated_order_qty_splits'].apply(ast.literal_eval)
        # if df.index[0] < old_df.index[-1]:
        #     old_df = old_df.loc[:df.index[0]]

        d = old_df1.to_dict(orient='index')
        account_status_list = [dict(timestamp=index, **row) for index, row in d.items()]

        old_df = old_df_full[old_df_full['sub_account_isolated_net_splits'].isna()]
    except:
        pass

def init():
    try:
        update_sub_transfers_df()
        fetch_sub_transfers()
        #TODO: does this cause problem being in init? Why was it not added from the beginning?
        fetch_account_status()
    except:
        pass


def archive():
    global account_status_list, sub_accounts_details, save_is_running, archive_is_running
    while (save_is_running):
        time.sleep(0.1)
    save_account_status()

    archive_is_running = True

    os.makedirs(ARCHIVE_FOLDER, exist_ok=True)
    now_time = datetime.now()
    now_time_str = now_time.strftime("%Y-%m-%d.csv")
    print(f"Saving Archive at {now_time_str} ...")

    shutil.copy2(STATUS_CSV_FILE, ARCHIVE_FOLDER + "/" + now_time_str)
    # account_status_list = []

    archive_is_running = False

    for sub_acc_name in sub_accounts_details.keys():
        sub_acc = sub_accounts_details[sub_acc_name]
        for symbol_name in sub_acc.keys():
            df = pd.DataFrame(sub_acc[symbol_name])
            df = df.set_index('timestamp', drop=True)
            df = df[['net_eur', 'total_eur', 'debt_in_eur', 'order_qty_in_eur']]
            target_folder = ARCHIVE_FOLDER + "/" + sub_acc_name + "/" + symbol_name + "/"
            os.makedirs(target_folder, exist_ok=True)
            df.to_csv(target_folder + "/" + now_time_str);

    sub_accounts_details = dict()


saved_time = datetime.now() - timedelta(hours=1)
def check_save():
    global saved_time
    now_time = datetime.now()
    if (now_time > saved_time) and (now_time.hour != saved_time.hour):  # time is passed and we are on a different hour
        fetch_account_status()
        save_account_status()
        saved_time = now_time

archived_time = datetime.now()
def check_save_archive():
    global archived_time
    now_time = datetime.now()
    if (now_time > saved_time) and (now_time.day != archived_time.day):  # time is passed and we are on a different day
        archive()
        archived_time = now_time


FETCH_PERIOD_MINUTES = 60
# Schedule the fetch_account_status function to run every minute
# print("TEST FETCHING ACCOUNT ...")
# fetch_account_status()
# print("TEST FETCHING SUB_TRANSFERS ...")
# fetch_sub_transfers()
# print("DONE TESTS")

@app.route('/name', methods=['GET'])
def get_name():
    return jsonify({"name": ACCOUNT_NAME})

@app.route('/last_status', methods=['GET'])
def get_last_status():
    global last_account_status_detail
    if last_account_status_detail is not None:
        # a = account_status_list[-1].copy()
        a = last_account_status_detail.copy()
        a['datetime'] = datetime.fromtimestamp(a['timestamp'])
        return jsonify(a)
    else:
        return jsonify({"error": "No account status available"})


@app.route('/sub_transfers_daily', methods=['GET'])
def get_last_transfers():
    global sub_transfers_daily, sub_transfers_df, sub_transfers_df_mod_time
    update_sub_transfers_df()
    if sub_transfers_daily is not None and sub_transfers_daily.shape[0] > 0:
        sub_trans = sub_transfers_daily.iloc[-15:].to_dict(orient='records')
        return jsonify(sub_trans), 200
    else:
        return jsonify({"error": "No account transfers available"})

@app.route('/last_events', methods=['GET'])
def get_latest_events():
    try:
        events_list = os.listdir(EVENTS_FOLDER)
        events_list = [file[:-4] for file in events_list if file.endswith('.csv')]
        return jsonify(events_list), 200
    except:
        return jsonify({"error": "Events Folder not accessible!!"}), 404

@app.route('/last_events/<target_file>', methods=['GET'])
def get_last_event_file(target_file):
    # Construct the file path
    file_path = os.path.join(EVENTS_FOLDER, target_file + ".csv")
    if not os.path.exists(file_path):
        return jsonify({"error": "File not found"}), 404
    try:
        df = pd.read_csv(file_path)
        events = df.iloc[-30:].to_dict(orient='records')
        # Convert to a list of OrderedDict to preserve the order
        ordered_events = [OrderedDict(event) for event in events]

        # return jsonify(events), 200
        # Convert to JSON manually to keep the list sorting
        response = json.dumps(ordered_events)
        return Response(response, mimetype='application/json')

    except Exception as e:
        return jsonify({"error": str(e)}), 500
    return jsonify({"error": "unsuccessful event file reading"}), 500

@app.route('/last_events/add_event/<table_name>', methods=['POST'])
def add_event(table_name):
    try:
        # Get the JSON data from the request
        content = request.json
        # table_name = content.get('table_name')
        timestamp = content.get('timestamp')
        msg_datetime = content.get('datetime')
        if not timestamp:
            if not msg_datetime:
                return jsonify({"error": "you should include a timestamp or datetime field!"}), 500
            try:
                timestamp = int(datetime.strptime(msg_datetime, "%Y-%m-%d %H:%M:%S").timestamp())
            except Exception as e:
                return jsonify({"error in time translation": str(e)}), 500
        
        data = content.get('data')
        if table_name is None or not data:
            return jsonify({"error": "Invalid input"}), 400
        file_path = os.path.join(EVENTS_FOLDER, f"{table_name}.csv")
        
        df = pd.DataFrame([data])
        print(data)
        print(df)
        df['timestamp'] = timestamp
        df['datetime'] = msg_datetime
        print(df)
        
        if os.path.exists(file_path):
            df_old = pd.read_csv(file_path)
            df = pd.concat([df_old, df])
            df.to_csv(file_path, index=False)
            # df.to_csv(file_path, mode='a', header=False, index=False)
        else:
            df.to_csv(file_path, index=False)
            # df.to_csv(file_path, mode='w', header=True, index=False)
        
        return jsonify({"message": "Data added successfully"}), 200
    
    except Exception as e:
        return jsonify({"error": str(e)}), 500

def run_schedule():
    while (1):  # Waiting for the clock to align with 5-minutes
        now_time = datetime.now()
        if (now_time.minute % FETCH_PERIOD_MINUTES == 0) and (now_time.second < 5):
            break
        time.sleep(1)
    print(f"Clock aligned. Now the Infinite Loop ...")
    while True:
        schedule.run_pending()
        time.sleep(1)


import threading
import argparse
def main():
    parser = argparse.ArgumentParser(description="A script that takes command-line arguments.")
    parser.add_argument("--config_file", type=str, default='', required=True, help="The address for the config json file (*.scfg)")

    args = parser.parse_args()

    config_filename = args.config_file
    if config_filename == '':
        raise Exception("NO CONFIG FILE IS SET!")
        exit(-1)

    read_json_config(config_filename)

    # # schedule.every(FETCH_PERIOD_MINUTES).minutes.do(fetch_account_status)
    schedule.every(1).minutes.do(check_save)
    schedule.every(1).minutes.do(check_save_archive)
    schedule.every(7).minutes.do(fetch_sub_transfers)

    # Start the scheduler in a separate thread
    init_load()
    init()  # TODO: does it have to be at the exact hour?
    # fetch_account_status()
    scheduler_thread = threading.Thread(target=run_schedule)
    scheduler_thread.start()

    # Start the Flask app
    app.run(host=HOST_IP_ADDRESS, port=HOST_PORT)


if __name__ == '__main__':
    main()
