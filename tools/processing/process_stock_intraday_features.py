import argparse
from concurrent.futures import ProcessPoolExecutor
from functools import partial
from pathlib import Path

import pandas as pd
from tqdm import tqdm


MINUTE_COLUMNS = {
    "trade_time": "Trade_time",
    "open": "Open",
    "close": "Close",
    "high": "High",
    "low": "Low",
    "vol": "Volume",
    "amount": "AMount",
}


def process_file(filepath: Path, dst_dir: Path):
    """标准化分钟行情字段，并以文件名中的股票代码标识每条记录。"""
    try:
        source_columns = list(MINUTE_COLUMNS)
        minute = pd.read_csv(filepath, usecols=source_columns)
        minute = minute[source_columns].rename(columns=MINUTE_COLUMNS)
        minute["Trade_time"] = pd.to_datetime(minute["Trade_time"])
        minute.insert(0, "Instrument", filepath.stem)

        out_path = dst_dir / filepath.name
        out_path.parent.mkdir(parents=True, exist_ok=True)
        minute.to_csv(out_path, index=False)
        return True

    except Exception as e:
        return f"{filepath.name}: {e}"


def main(minute_dir: str, dst_dir: str, workers: int = 8):
    minute_dir = Path(minute_dir)
    dst_dir = Path(dst_dir)

    if not minute_dir.exists():
        print(f"❌ 分钟目录不存在: {minute_dir}")
        return

    files = list(minute_dir.glob("*.csv"))

    if not files:
        print(f"❌ 没有找到CSV文件: {minute_dir}")
        return

    print(f"🚀 处理 {len(files)} 个文件 | workers={workers}")

    process_func = partial(process_file, dst_dir=dst_dir)

    success, errors = 0, []

    with ProcessPoolExecutor(max_workers=workers) as executor:
        for res in tqdm(
            executor.map(process_func, files, chunksize=20),
            total=len(files),
            desc="Processing",
        ):
            if res is True:
                success += 1
            else:
                errors.append(res)

    print("\n📊 统计结果:")
    print(f"  ✅ 成功: {success}")
    print(f"  ❌ 失败: {len(errors)}")

    if errors:
        print("\n⚠️ 错误详情:")
        for e in errors[:20]:  # 避免刷屏
            print("  ", e)

    print("\n✅ 完成")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="按股票标准化分钟行情 CSV")

    parser.add_argument(
        "--src_minute_dir", default="./raw_data/stock/5min",
        help="原始分钟行情目录，默认 %(default)s",
    )
    parser.add_argument(
        "--dst_dir", default="./data/features/stock/5min",
        help="标准化分钟行情的输出目录，默认 %(default)s",
    )
    parser.add_argument("--workers", type=int, default=8)

    args = parser.parse_args()

    main(
        minute_dir=args.src_minute_dir,
        dst_dir=args.dst_dir,
        workers=args.workers,
    )
