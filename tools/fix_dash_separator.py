"""把 `邮箱---密码`（三横线）统一改成 `邮箱----密码`（四横线）。

GSA/web 两个协议的账号解析都要求四横线分隔：fastcheck.task_io.read_accounts
和 clusterlab.executor._split_account。三横线不报错，整行会被当成账号、密码
留空，Apple 在 init 阶段回 -20970（"account information was entered
incorrectly"），面板上表现为"已失效"。

用法：
    python3 tools/fix_dash_separator.py 文件或目录 [...]
    python3 tools/fix_dash_separator.py --dry-run 2026-11-17_已失效.txt
    python3 tools/fix_dash_separator.py --in-place 账号目录/

默认另存为 <原名>_4dash.txt，--in-place 才覆盖原文件。
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

DASHES = re.compile(r'-{3,}')


def fix_line(line: str) -> tuple[str, bool]:
    """把第一处 3 个以上横线的分隔符规范成恰好 4 个。"""
    text = line.strip()
    match = DASHES.search(text)
    if match is None or '@' not in text[:match.start()]:
        return line, False
    if match.group() == '----':
        return line, False
    return text[:match.start()] + '----' + text[match.end():], True


def fix_file(path: Path, *, dry_run: bool, in_place: bool) -> tuple[Path, int, int]:
    raw = path.read_text(encoding='utf-8-sig').splitlines()
    lines, changed = [], 0
    for line in raw:
        if not line.strip():
            continue
        fixed, did = fix_line(line)
        changed += int(did)
        lines.append(fixed)
    name = path.stem[:-len('_4dash')] if path.stem.endswith('_4dash') else path.stem
    target = path if in_place else path.with_name(name + '_4dash.txt')
    if not dry_run:
        target.write_text('\n'.join(lines) + '\n', encoding='utf-8')
    return target, changed, len(lines)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description='统一账号文件分隔符为四横线')
    parser.add_argument('paths', nargs='+', help='账号文件或包含 .txt 的目录')
    parser.add_argument('--dry-run', action='store_true', help='只报告，不写文件')
    parser.add_argument('--in-place', action='store_true', help='覆盖原文件而不是另存')
    options = parser.parse_args(argv)
    files: list[Path] = []
    for value in options.paths:
        path = Path(value).expanduser()
        if path.is_dir():
            files.extend(sorted(path.glob('*.txt')))
        elif path.is_file():
            files.append(path)
        else:
            print(f'跳过不存在的路径：{path}', file=sys.stderr)
    if not files:
        print('没有可处理的文件。', file=sys.stderr)
        return 1
    exit_code = 0
    for path in files:
        try:
            target, changed, total = fix_file(path, dry_run=options.dry_run,
                                              in_place=options.in_place)
        except (OSError, UnicodeDecodeError) as exc:
            print(f'{path}：读取失败（{type(exc).__name__}）', file=sys.stderr)
            exit_code = 1
            continue
        action = '需修正' if options.dry_run else f'写入 {target}'
        print(f'{path}：{total} 行，其中 {changed} 行分隔符不规范；{action}')
    return exit_code


if __name__ == '__main__':
    raise SystemExit(main())
