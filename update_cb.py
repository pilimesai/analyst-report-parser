"""
update_cb.py
自動抓取兩大 CB 資料庫：
1. 預計發行專區 (近期掛牌、申報生效、董事會決議) -> 近期發行CB.csv
2. 已發行專區 (全市場所有已發行CB中，股價低於轉換價且尚未到期者) -> 目前股價低於CB轉換價.csv
"""
import os
import json
import datetime
import subprocess
import sys
import pandas as pd
import requests
import urllib3
urllib3.disable_warnings()

def scrape_expected_cb():
    print("正在請求 PSCNet 預計發行 CB 專區 API...")
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36',
        'Referer': 'https://cbas16889.pscnet.com.tw/marketInfo/expectedRelease',
        'Accept': 'application/json, text/plain, */*'
    }
    apis = {}
    for name in ["GetRecentlyListed", "GetRecentlyEffectively", "GetBoardAnnouncement"]:
        url = f"https://cbas16889.pscnet.com.tw/api/CbasQuote/{name}"
        try:
            r = requests.get(url, headers=headers, verify=False, timeout=15)
            if r.status_code == 200:
                result = r.json().get("result", [])
                if isinstance(result, list):
                    apis[name] = result
                    print(f"  [獲取成功] {name} ({len(result)} 筆)")
        except Exception as e:
            print(f"  [獲取失敗] {name}: {e}")

    output_rows = []

    # 1. 近期掛牌 (已定價/即將掛牌上櫃)
    for item in apis.get("GetRecentlyListed", []):
        code = str(item.get("code", "")).strip()
        if not code or not any(c.isdigit() for c in code):
            continue
        output_rows.append({
            "股票代號": code,
            "CB名稱": str(item.get("cb_name", "")).strip(),
            "CB代號": str(item.get("cb_code", "")).strip(),
            "進度狀態": "近期掛牌",
            "主辦券商": str(item.get("host_broker", "")).strip(),
            "發行量(億)": str(item.get("circulation", "")).strip(),
            "轉換價格": str(item.get("conversion_price", "")).strip(),
            "掛牌日/進度日": str(item.get("listing_day", "")).strip(),
            "備註": str(item.get("remark", "")).strip()
        })

    # 2. 申報生效 (主管機關已核准生效)
    for item in apis.get("GetRecentlyEffectively", []):
        code = str(item.get("code", "")).strip()
        if not code or not any(c.isdigit() for c in code):
            continue
        effective_date = str(item.get("expected_effective_date", "")).strip() or str(item.get("announcement_day", "")).strip()
        output_rows.append({
            "股票代號": code,
            "CB名稱": str(item.get("cb_name", "")).strip(),
            "CB代號": str(item.get("cb_code", "")).strip(),
            "進度狀態": "申報生效",
            "主辦券商": str(item.get("host_broker", "")).strip(),
            "發行量(億)": str(item.get("circulation", "")).strip(),
            "轉換價格": str(item.get("tentative_premium_rate", "")).strip(),
            "掛牌日/進度日": effective_date,
            "備註": str(item.get("remark", "")).strip()
        })

    # 3. 董事會決議 (董事會通過發行)
    for item in apis.get("GetBoardAnnouncement", []):
        code = str(item.get("code", "")).strip()
        if not code or not any(c.isdigit() for c in code):
            continue
        output_rows.append({
            "股票代號": code,
            "CB名稱": str(item.get("cb_name", "")).strip(),
            "CB代號": str(item.get("cb_code", "")).strip(),
            "進度狀態": "董事會決議",
            "主辦券商": str(item.get("host_broker", "")).strip(),
            "發行量(億)": str(item.get("circulation", "")).strip(),
            "轉換價格": str(item.get("tentative_premium_rate", "")).strip(),
            "掛牌日/進度日": str(item.get("announcement_day", "")).strip(),
            "備註": str(item.get("remark", "")).strip()
        })

    return output_rows


def scrape_issued_cb_schedules(expected_rows=None):
    """從已發行專區 API 獲取全市場所有已發行 CB，同時篩選：
    1. 股價低於轉換價且未過期、餘額 >= 70% 之標的 -> 目前股價低於CB轉換價.csv
    2. 到期日一年內 (30~365天) 且轉換率 < 10% (餘額比例 > 90%) 之標的 -> CB一年內到期低轉換率.csv
       （並自動排除同股號已有「近期發行新 CB」或「其他到期日 > 1 年之較新 CB」的疑似借新還舊標的）
    """
    print("\n正在獲取全市場已發行 CB 名單 (GetIssuedCBSchedule)...")
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36',
        'Referer': 'https://cbas16889.pscnet.com.tw/marketInfo/issued',
        'Accept': 'application/json, text/plain, */*'
    }
    url = 'https://cbas16889.pscnet.com.tw/api/CbasQuote/GetIssuedCBSchedule'
    try:
        r = requests.get(url, headers=headers, verify=False, timeout=20)
        if r.status_code != 200:
            print(f"[ERR] 獲取已發行 CB 失敗，狀態碼: {r.status_code}")
            return [], []
        items = r.json().get('result', [])
        print(f"  [成功獲取] 全市場已發行 CB 共 {len(items)} 檔")
    except Exception as e:
        print(f"[ERR] 連線失敗: {e}")
        return [], []

    today = datetime.date.today()

    # 建立「疑似借新還舊」對照表：
    # 1) 同股號出現在預計發行 CB 名單（董事會決議／申報生效／近期掛牌），如安勤三＋安勤四
    expected_cb_map = {}
    for row in (expected_rows or []):
        sc = str(row.get("股票代號", "")).strip()
        cname = str(row.get("CB名稱", "")).strip()
        if sc:
            expected_cb_map.setdefault(sc, []).append(cname or "新發行CB")

    # 2) 同股號已存在另一檔到期日 > 365 天之較新未到期 CB，如正德七＋正德八
    later_issued_cb_map = {}
    for item in items:
        sc = str(item.get('convert_target_code', '')).strip()
        cname = str(item.get('underlying_bond', '')).strip()
        exp_str = str(item.get('expiry_date', '')).strip()
        if not sc or not exp_str:
            continue
        try:
            parts = exp_str.replace('-', '/').split('/')
            if len(parts) == 3:
                exp_d = datetime.date(int(parts[0]), int(parts[1]), int(parts[2]))
                if (exp_d - today).days > 365:
                    later_issued_cb_map.setdefault(sc, []).append(cname or exp_str)
        except Exception:
            pass

    below_results = []
    near_expiry_results = []

    for item in items:
        stock_code = str(item.get('convert_target_code', '')).strip()
        cb_name = str(item.get('underlying_bond', '')).strip()
        cb_code = str(item.get('bond_code', '')).strip()

        try:
            stock_price = float(item.get('underlying_stock_market_price') or 0)
            conv_price = float(item.get('conversion_price') or 0)
        except:
            continue

        expiry_str = str(item.get('expiry_date', '')).strip()
        days_left = None
        if expiry_str:
            try:
                parts = expiry_str.replace('-', '/').split('/')
                if len(parts) == 3:
                    exp_date = datetime.date(int(parts[0]), int(parts[1]), int(parts[2]))
                    days_left = (exp_date - today).days
                    if days_left < 0:
                        continue  # 到期日已過期，略過
            except:
                pass

        balance_ratio = str(item.get('balance_ratio', '')).strip()
        try:
            bal_num = float(balance_ratio.replace('%', '').strip())
        except:
            bal_num = None

        circulation = str(item.get('circulation', '')).strip()
        diff_pct = round(((stock_price - conv_price) / conv_price) * 100, 2) if (stock_price > 0 and conv_price > 0) else None

        # 條件 1：目前股價 < CB轉換價、折價在 -40% 以內、剩餘天數 >= 30 天、餘額 >= 70%
        if (
            stock_price > 0 and conv_price > 0 and stock_price < conv_price
            and diff_pct is not None and diff_pct >= -40.0
            and (days_left is None or days_left >= 30)
            and bal_num is not None and bal_num >= 70.0
        ):
            conv_rate_below = round(max(0.0, 100.0 - bal_num), 2)
            below_results.append({
                '股票代號': stock_code,
                'CB名稱': cb_name,
                'CB代號': cb_code,
                '目前股價': stock_price,
                'CB轉換價': conv_price,
                '折價幅度': f"{diff_pct}%",
                '到期日': expiry_str,
                '目前轉換率(%)': f"{conv_rate_below:.2f}%",
                '餘額比例(%)': f"{balance_ratio}%" if balance_ratio else "",
                '發行規模(億)': circulation
            })

        # 條件 2：防失真篩選 —— 到期日 30~365 天內、轉換率 < 10% (餘額 > 90%)、折溢價落在 -30% ~ +30%
        # (< -30% 為深價外躺平還本；>= +30% 已觸及積極轉換/強贖警戒區，未滿 +30% 即使 CB 爆量也不屬積極轉換)
        # 並排除同股號已有籌備中或較新發行之 CB（類借新還舊，舊債到期逼拉邏輯失效）
        if (
            days_left is not None and 30 <= days_left <= 365
            and bal_num is not None and bal_num > 90.0
            and diff_pct is not None and -30.0 <= diff_pct < 30.0
        ):
            refinancing_cbs = []
            if stock_code in expected_cb_map:
                refinancing_cbs.extend(expected_cb_map[stock_code])
            for newer_cb in later_issued_cb_map.get(stock_code, []):
                if newer_cb != cb_name and newer_cb not in refinancing_cbs:
                    refinancing_cbs.append(newer_cb)
            if refinancing_cbs:
                print(f"  [排除疑似借新還舊] {stock_code} {cb_name} (另有新債/較新CB: {', '.join(refinancing_cbs)})")
                continue

            conv_rate = round(max(0.0, 100.0 - bal_num), 2)
            raw_prem = str(item.get('premium_rate', '')).strip()
            try:
                prem_num = float(raw_prem)
                prem_str = f"{prem_num:+.2f}%"
            except Exception:
                prem_num = None
                prem_str = ""
            raw_vol5 = str(item.get('average_daily_volume_of_convertible_bonds_5d', '')).strip()
            try:
                vol5_val = round(float(raw_vol5), 1)
            except Exception:
                vol5_val = ""
            # 狀態標籤：未逾轉換價 +30% 時，CB 放量且維持正溢價多屬籌碼卡位而非積極轉換
            if isinstance(vol5_val, float) and vol5_val >= 20.0 and (prem_num is None or prem_num > 0):
                status_tag = "🔥CB放量卡位"
            elif diff_pct >= 0:
                status_tag = "✅剛站上轉換價"
            else:
                status_tag = "📌價外蓄勢"
            near_expiry_results.append({
                '股票代號': stock_code,
                'CB名稱': cb_name,
                'CB代號': cb_code,
                '目前股價': stock_price,
                'CB轉換價': conv_price,
                '折溢價(%)': f"{diff_pct:+.2f}%",
                '溢價率(%)': prem_str,
                'CB5日均量': vol5_val,
                '到期日': expiry_str,
                '剩餘天數': days_left,
                '目前轉換率(%)': f"{conv_rate:.2f}%",
                '餘額比例(%)': f"{bal_num:.2f}%",
                '發行規模(億)': circulation,
                '狀態判讀': status_tag
            })

    # 條件 1 依折價幅度由淺至深排序（最接近轉換價、最容易拉過去的排最前）
    below_results.sort(key=lambda x: float(x['折價幅度'].replace('%', '')), reverse=True)
    # 條件 2 依剩餘天數由少到多排序（最快到期排最前面）
    near_expiry_results.sort(key=lambda x: (x['剩餘天數'], float(x['目前轉換率(%)'].replace('%', ''))))
    print(f"  [篩選完成] 目前股價低於轉換價且未過期之 CB 共 {len(below_results)} 檔")
    print(f"  [篩選完成] 一年內到期且轉換率<10% 之 CB 共 {len(near_expiry_results)} 檔")
    return below_results, near_expiry_results


def main():
    repo_dir = os.path.dirname(os.path.abspath(__file__))
    
    # 1. 抓取近期發行 CB
    expected_rows = scrape_expected_cb()
    if expected_rows:
        df_expected = pd.DataFrame(expected_rows,
                                   columns=["股票代號", "CB名稱", "CB代號", "進度狀態",
                                            "主辦券商", "發行量(億)", "轉換價格",
                                            "掛牌日/進度日", "備註"])
        out_path1 = os.path.join(repo_dir, "近期發行CB.csv")
        df_expected.to_csv(out_path1, index=False, encoding="utf-8-sig")
        print(f"[OK] 已儲存近期發行CB至 {out_path1}")

    # 2. 抓取目前股價低於轉換價 & 一年內到期且轉換率<10% 之全市場 CB（傳入近期發行CB排除借新還舊）
    below_rows, near_expiry_rows = scrape_issued_cb_schedules(expected_rows)
    if below_rows:
        df_below = pd.DataFrame(below_rows,
                                columns=['股票代號', 'CB名稱', 'CB代號', '目前股價',
                                         'CB轉換價', '折價幅度', '到期日',
                                         '目前轉換率(%)', '餘額比例(%)', '發行規模(億)'])
        out_path2 = os.path.join(repo_dir, "目前股價低於CB轉換價.csv")
        df_below.to_csv(out_path2, index=False, encoding="utf-8-sig")
        print(f"[OK] 已儲存目前股價低於CB轉換價至 {out_path2}")

    if near_expiry_rows is not None:
        df_near = pd.DataFrame(near_expiry_rows,
                               columns=['股票代號', 'CB名稱', 'CB代號', '目前股價',
                                        'CB轉換價', '折溢價(%)', '溢價率(%)', 'CB5日均量',
                                        '到期日', '剩餘天數', '目前轉換率(%)', '餘額比例(%)',
                                        '發行規模(億)', '狀態判讀'])
        out_path3 = os.path.join(repo_dir, "CB一年內到期低轉換率.csv")
        df_near.to_csv(out_path3, index=False, encoding="utf-8-sig")
        print(f"[OK] 已儲存CB一年內到期低轉換率至 {out_path3}")

    # 3. 推送到 GitHub
    print("\n正在推送到 GitHub...")
    try:
        cb_files = ["近期發行CB.csv", "目前股價低於CB轉換價.csv", "CB一年內到期低轉換率.csv"]
        subprocess.check_call(["git", "add"] + cb_files, cwd=repo_dir)
        status = subprocess.check_output(
            ["git", "status", "--porcelain"], cwd=repo_dir
        ).decode("utf-8")
        if any(f in status for f in cb_files):
            subprocess.check_call(
                ["git", "commit", "-m", "auto: update CB lists (upcoming, below conv, near-expiry low-conv)"],
                cwd=repo_dir
            )
            subprocess.check_call(["git", "push"], cwd=repo_dir)
            print("[OK] 成功推送到 GitHub！")
        else:
            print("[OK] 資料沒有變動，無須推送。")
    except Exception as e:
        print(f"[ERR] 推送失敗: {e}")


if __name__ == "__main__":
    main()
