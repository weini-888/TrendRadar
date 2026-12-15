# coding=utf-8
"""
AI 筛选流水线

从 context.py 提取的完整 AI 筛选业务流程：
标签管理 → 待分类新闻收集 → 批量 AI 分类 → 结果保存 → 报告数据转换
"""

# [CUSTOM-INCREMENTAL] 引入跨库区间查询、游标解析与跨日冷启动继承所需标准库
import json
import os
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

from trendradar.ai.filter import AIFilter, AIFilterResult
from trendradar.utils.time import (
    DEFAULT_TIMEZONE,
    convert_time_for_display,
    format_iso_time_friendly,
    is_within_days,
)


class AIFilterPipeline:
    """AI 筛选流水线，编排标签提取、批量分类、结果存储的完整流程"""

    def __init__(
        self,
        config: Dict[str, Any],
        storage_manager: Any,
        get_time_func: Callable,
    ):
        self.config = config
        self.storage = storage_manager
        self.get_time = get_time_func

        self._ai_config = config.get("AI", {})
        self._filter_config = config.get("AI_FILTER", {})
        self._debug = config.get("DEBUG", False)

        rss_config = config.get("RSS", {})
        self._rss_enabled = rss_config.get("ENABLED", False)
        self._rss_feeds = rss_config.get("FEEDS", [])

        freshness_config = rss_config.get("FRESHNESS_FILTER", {})
        self._freshness_enabled = freshness_config.get("ENABLED", True)
        self._default_max_age_days = freshness_config.get("MAX_AGE_DAYS", 3)
        self._timezone = config.get("TIMEZONE", DEFAULT_TIMEZONE)

        self._priority_sort_enabled = config.get("FILTER", {}).get("PRIORITY_SORT_ENABLED", False)
        self._rank_threshold = config.get("RANK_THRESHOLD", 50)
        self._max_news = config.get("MAX_NEWS_PER_KEYWORD", 0)

        self._feed_max_age_map = self._build_feed_max_age_map()

    def _build_feed_max_age_map(self) -> Dict[str, int]:
        result = {}
        for feed_cfg in self._rss_feeds:
            feed_id = feed_cfg.get("id", "")
            max_age = feed_cfg.get("max_age_days")
            if max_age is not None:
                try:
                    result[feed_id] = int(max_age)
                except (ValueError, TypeError):
                    pass
        return result

    # =========================================================================
    # [CUSTOM-INCREMENTAL] 开始：跨日冷启动继承 + 跨自然日混合区间查询
    # =========================================================================
    def _get_output_dir(self) -> Path:
        data_dir = getattr(self.storage, "data_dir", None)
        if data_dir:
            return Path(data_dir)
        return Path("output")

    def _inherit_yesterday_tags(self, effective_interests_file: str, current_hash: str) -> bool:
        """
        跨日冷启动标签继承：
        若今天新库尚无标签，先检查昨天 news DB 是否存在且 prompt_hash 一致；
        存在且一致则直接拷贝昨日 active 标签，否则返回 False 走原版全新提取流程。
        """
        output_dir = self._get_output_dir()
        yesterday_str = (self.get_time() - timedelta(days=1)).strftime("%Y-%m-%d")
        yesterday_db = output_dir / "news" / f"{yesterday_str}.db"
        if not yesterday_db.exists():
            return False

        try:
            conn = sqlite3.connect(str(yesterday_db))
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                """
                SELECT tag, description, priority, prompt_hash
                FROM ai_filter_tags
                WHERE status = 'active' AND interests_file = ?
                ORDER BY priority ASC, id ASC
                """,
                (effective_interests_file,),
            ).fetchall()
            conn.close()

            if not rows:
                return False
            # 只要 ai_interests.txt 变更过（hash 不一致），放弃继承走正常更新流程
            if any((r["prompt_hash"] or "") != current_hash for r in rows):
                return False

            tags_data = [
                {
                    "tag": r["tag"],
                    "description": r["description"] or "",
                    "priority": r["priority"],
                }
                for r in rows
            ]
            tags_data = _with_ordered_priorities(tags_data, start_priority=1)
            if not tags_data:
                return False

            new_version = self.storage.get_latest_ai_filter_tag_version() + 1
            saved = self.storage.save_ai_filter_tags(
                tags_data, new_version, current_hash, interests_file=effective_interests_file
            )
            print(f"[AI筛选] 跨日冷启动：已从昨日库 ({yesterday_str}) 继承 {saved} 个标签（跳过 AI 标签提取）")
            return saved > 0
        except Exception as e:
            print(f"[AI筛选] 尝试继承昨日标签失败，将回退全新提取: {e}")
            return False

    def _inherit_yesterday_classifications(
        self,
        pending_news: List[Dict],
        pending_rss: List[Dict],
        active_tags: List[Dict],
        effective_interests_file: str,
        current_hash: str,
    ) -> Tuple[List[Dict], List[Dict]]:
        """
        跨日冷启动评分/状态继承：
        若昨日库存在且兴趣 hash 一致，将今天待分析队列中昨日已处理过的标题直接复用昨日结果，
        仅把真正未出现过的新标题留给 DeepSeek 分类。昨日库不存在则原样返回。
        """
        if not pending_news and not pending_rss:
            return pending_news, pending_rss

        output_dir = self._get_output_dir()
        yesterday_str = (self.get_time() - timedelta(days=1)).strftime("%Y-%m-%d")
        yesterday_news_db = output_dir / "news" / f"{yesterday_str}.db"
        if not yesterday_news_db.exists():
            return pending_news, pending_rss

        today_tag_id_map = {t["tag"]: t["id"] for t in active_tags if t.get("tag")}
        if not today_tag_id_map:
            return pending_news, pending_rss

        try:
            conn = sqlite3.connect(str(yesterday_news_db))
            conn.row_factory = sqlite3.Row

            # 校验昨日库使用的兴趣描述 hash 与今天一致，不一致则不复用旧分
            hash_row = conn.execute(
                """
                SELECT prompt_hash FROM ai_filter_tags
                WHERE status = 'active' AND interests_file = ?
                LIMIT 1
                """,
                (effective_interests_file,),
            ).fetchone()
            if not hash_row or (hash_row["prompt_hash"] or "") != current_hash:
                conn.close()
                return pending_news, pending_rss

            # 检查昨日库是否存在 ai_filter_analyzed_news 表及其字段
            analyzed_cols = set()
            has_analyzed_tbl = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='ai_filter_analyzed_news'"
            ).fetchone()
            if has_analyzed_tbl:
                analyzed_cols = {
                    r["name"] for r in conn.execute("PRAGMA table_info(ai_filter_analyzed_news)").fetchall()
                }

            # 1. 加载昨日热榜已匹配结果 & 已分析标题集合
            y_hot_matched: Dict[str, Tuple[str, float]] = {}
            y_hot_analyzed: set = set()
            if pending_news:
                for row in conn.execute(
                    """
                    SELECT n.title, t.tag, r.relevance_score
                    FROM ai_filter_results r
                    JOIN ai_filter_tags t ON r.tag_id = t.id
                    JOIN news_items n ON r.news_item_id = n.id
                    WHERE r.source_type = 'hotlist'
                      AND r.status = 'active'
                      AND t.status = 'active'
                      AND t.interests_file = ?
                    """,
                    (effective_interests_file,),
                ):
                    t_key = (row["title"] or "").strip()
                    if not t_key:
                        continue
                    prev = y_hot_matched.get(t_key)
                    sc = float(row["relevance_score"] or 0.0)
                    if prev is None or sc > prev[1]:
                        y_hot_matched[t_key] = (row["tag"], sc)

                if {"news_item_id", "source_type", "interests_file"}.issubset(analyzed_cols):
                    hash_cond = "AND a.prompt_hash = ?" if "prompt_hash" in analyzed_cols else ""
                    params = (effective_interests_file, current_hash) if hash_cond else (effective_interests_file,)
                    for row in conn.execute(
                        f"""
                        SELECT n.title
                        FROM ai_filter_analyzed_news a
                        JOIN news_items n ON a.news_item_id = n.id
                        WHERE a.source_type = 'hotlist'
                          AND a.interests_file = ?
                          {hash_cond}
                        """,
                        params,
                    ):
                        t_key = (row["title"] or "").strip()
                        if t_key:
                            y_hot_analyzed.add(t_key)

            # 2. 加载昨日 RSS 已匹配结果 & 已分析标题集合
            y_rss_matched: Dict[str, Tuple[str, float]] = {}
            y_rss_analyzed: set = set()
            yesterday_rss_db = output_dir / "rss" / f"{yesterday_str}.db"
            if pending_rss and self._rss_enabled and yesterday_rss_db.exists():
                rconn = sqlite3.connect(str(yesterday_rss_db))
                rconn.row_factory = sqlite3.Row
                y_rss_id_to_title = {
                    r["id"]: (r["title"] or "").strip()
                    for r in rconn.execute("SELECT id, title FROM rss_items")
                }
                rconn.close()

                for row in conn.execute(
                    """
                    SELECT r.news_item_id, t.tag, r.relevance_score
                    FROM ai_filter_results r
                    JOIN ai_filter_tags t ON r.tag_id = t.id
                    WHERE r.source_type = 'rss'
                      AND r.status = 'active'
                      AND t.status = 'active'
                      AND t.interests_file = ?
                    """,
                    (effective_interests_file,),
                ):
                    t_key = y_rss_id_to_title.get(row["news_item_id"], "")
                    if not t_key:
                        continue
                    prev = y_rss_matched.get(t_key)
                    sc = float(row["relevance_score"] or 0.0)
                    if prev is None or sc > prev[1]:
                        y_rss_matched[t_key] = (row["tag"], sc)

                if {"news_item_id", "source_type", "interests_file"}.issubset(analyzed_cols):
                    hash_cond = "AND prompt_hash = ?" if "prompt_hash" in analyzed_cols else ""
                    params = (effective_interests_file, current_hash) if hash_cond else (effective_interests_file,)
                    for row in conn.execute(
                        f"""
                        SELECT news_item_id
                        FROM ai_filter_analyzed_news
                        WHERE source_type = 'rss'
                          AND interests_file = ?
                          {hash_cond}
                        """,
                        params,
                    ):
                        t_key = y_rss_id_to_title.get(row["news_item_id"], "")
                        if t_key:
                            y_rss_analyzed.add(t_key)

            conn.close()

            # 3. 过滤待分析队列，复用昨日已打分/已分析条目
            inherited_results: List[Dict] = []
            inherited_hot_ids: List[int] = []
            remaining_news: List[Dict] = []
            for n in pending_news:
                t_key = (n.get("title") or "").strip()
                if t_key in y_hot_matched and y_hot_matched[t_key][0] in today_tag_id_map:
                    tag_name, sc = y_hot_matched[t_key]
                    inherited_results.append({
                        "news_item_id": n["id"],
                        "tag_id": today_tag_id_map[tag_name],
                        "score": sc,
                        "relevance_score": sc,
                        "source_type": "hotlist",
                    })
                    inherited_hot_ids.append(n["id"])
                elif t_key in y_hot_analyzed:
                    inherited_hot_ids.append(n["id"])
                else:
                    remaining_news.append(n)

            inherited_rss_ids: List[int] = []
            remaining_rss: List[Dict] = []
            for n in pending_rss:
                t_key = (n.get("title") or "").strip()
                if t_key in y_rss_matched and y_rss_matched[t_key][0] in today_tag_id_map:
                    tag_name, sc = y_rss_matched[t_key]
                    inherited_results.append({
                        "news_item_id": n["id"],
                        "tag_id": today_tag_id_map[tag_name],
                        "score": sc,
                        "relevance_score": sc,
                        "source_type": "rss",
                    })
                    inherited_rss_ids.append(n["id"])
                elif t_key in y_rss_analyzed:
                    inherited_rss_ids.append(n["id"])
                else:
                    remaining_rss.append(n)

            if inherited_hot_ids or inherited_rss_ids:
                self._save_results(
                    inherited_results,
                    inherited_hot_ids,
                    inherited_rss_ids,
                    effective_interests_file,
                    current_hash,
                )
                print(
                    f"[AI筛选] 跨日缓存继承 ({yesterday_str}): "
                    f"热榜复用 {len(inherited_hot_ids)} 条, RSS复用 {len(inherited_rss_ids)} 条 "
                    f"(其中命中 {len(inherited_results)} 条); "
                    f"剩余发送AI: 热榜 {len(remaining_news)} 条, RSS {len(remaining_rss)} 条"
                )

            return remaining_news, remaining_rss
        except Exception as e:
            print(f"[AI筛选] 尝试继承昨日评分缓存失败，按全量待分析处理: {e}")
            return pending_news, pending_rss

    def _get_last_report_cursor(self, now_dt: datetime, output_dir: Path) -> str:
        """获取上一次正式报告的时间戳 (YYYY-MM-DD HH:MM，本地时区)"""
        cursor_file = output_dir / ".last_report_cursor.json"
        if cursor_file.exists():
            try:
                data = json.loads(cursor_file.read_text(encoding="utf-8"))
                last_ts = str(data.get("last_report_time", "")).strip()
                if last_ts:
                    return last_ts
            except Exception:
                pass

        # 回退：从昨天和今天的 news 库 period_executions 表读取最近一次 push 时间
        tz = ZoneInfo(self._timezone)
        utc = ZoneInfo("UTC")
        latest_local_ts: Optional[str] = None
        for delta_days in (1, 0):
            date_str = (now_dt - timedelta(days=delta_days)).strftime("%Y-%m-%d")
            news_db = output_dir / "news" / f"{date_str}.db"
            if not news_db.exists():
                continue
            try:
                conn = sqlite3.connect(str(news_db))
                row = conn.execute(
                    "SELECT MAX(executed_at) FROM period_executions WHERE action = 'push'"
                ).fetchone()
                conn.close()
                if row and row[0]:
                    raw_ts = str(row[0]).strip()[:19]
                    dt_utc = datetime.strptime(raw_ts, "%Y-%m-%d %H:%M:%S").replace(tzinfo=utc)
                    local_str = dt_utc.astimezone(tz).strftime("%Y-%m-%d %H:%M")
                    if latest_local_ts is None or local_str > latest_local_ts:
                        latest_local_ts = local_str
            except Exception:
                pass

        if latest_local_ts:
            return latest_local_ts

        # 首次运行无历史推送记录时，默认回溯 12 小时
        return (now_dt - timedelta(hours=12)).strftime("%Y-%m-%d %H:%M")

    def _get_interval_ai_filter_results(self, effective_interests_file: str) -> Optional[List[Dict]]:
        """
        跨自然日混合查询 AI 筛选结果：
        1. 热榜：纳入 [since_str, now_str] 区间新增（is_interval_new=True）
                 + 今天更早出现但最新一轮抓取仍在榜的老热榜（is_interval_new=False，保留走势）
        2. RSS ：纳入 [since_str, now_str] 区间新增（is_interval_new=True，供顶部新增区与 AI 分析）
                 + 今天全天其余已筛选条目（is_interval_new=False，供下方全天订阅回溯区）
        """
        output_dir = self._get_output_dir()
        now_dt = self.get_time()
        now_str = now_dt.strftime("%Y-%m-%d %H:%M")
        since_str = self._get_last_report_cursor(now_dt, output_dir)

        today_str = now_dt.strftime("%Y-%m-%d")
        yesterday_str = (now_dt - timedelta(days=1)).strftime("%Y-%m-%d")
        target_dates = [yesterday_str, today_str] if since_str[:10] <= yesterday_str else [today_str]

        print(f"[AI筛选] 跨库区间增量查询: {since_str} ~ {now_str} (覆盖日期: {', '.join(target_dates)})")

        merged_results: List[Dict] = []
        hotlist_scope_total = 0
        rss_scope_total = 0
        found_any_db = False

        for date_str in target_dates:
            news_db = output_dir / "news" / f"{date_str}.db"
            if not news_db.exists():
                continue
            found_any_db = True

            try:
                conn = sqlite3.connect(str(news_db))
                conn.row_factory = sqlite3.Row

                # 获取今天最新一轮抓取时间（用于判定早间老热榜当前是否仍在榜）
                latest_today_norm = ""
                if date_str == today_str:
                    max_row = conn.execute("SELECT MAX(last_crawl_time) AS max_t FROM news_items").fetchone()
                    if max_row and max_row["max_t"]:
                        latest_today_norm = str(max_row["max_t"]).replace("-", ":")

                # 统计纳入本次报告范围的原始热榜条目总数
                for row in conn.execute("SELECT first_crawl_time, last_crawl_time FROM news_items"):
                    fct = (row["first_crawl_time"] or "").replace("-", ":")
                    lct = (row["last_crawl_time"] or "").replace("-", ":")
                    in_interval = bool(fct and since_str < f"{date_str} {fct}" <= now_str)
                    still_on_board = bool(date_str == today_str and latest_today_norm and lct == latest_today_norm)
                    if in_interval or still_on_board:
                        hotlist_scope_total += 1

                # 查询热榜 AI 筛选命中记录
                hot_rows = conn.execute(
                    """
                    SELECT
                        r.news_item_id,
                        r.relevance_score,
                        t.tag,
                        t.description AS tag_description,
                        t.priority AS tag_priority,
                        n.title,
                        n.platform_id AS source_id,
                        COALESCE(p.name, n.platform_id) AS source_name,
                        n.rank,
                        n.url,
                        n.mobile_url,
                        n.first_crawl_time,
                        n.last_crawl_time,
                        n.crawl_count
                    FROM ai_filter_results r
                    JOIN ai_filter_tags t ON r.tag_id = t.id
                    JOIN news_items n ON r.news_item_id = n.id
                    LEFT JOIN platforms p ON n.platform_id = p.id
                    WHERE r.source_type = 'hotlist'
                      AND r.status = 'active'
                      AND t.status = 'active'
                      AND t.interests_file = ?
                    """,
                    (effective_interests_file,),
                ).fetchall()

                # 读取排名轨迹
                rank_map: Dict[int, List[int]] = {}
                for rh in conn.execute("SELECT news_item_id, rank FROM rank_history ORDER BY id ASC"):
                    rank_map.setdefault(rh["news_item_id"], []).append(rh["rank"])

                for row in hot_rows:
                    fct_raw = row["first_crawl_time"] or ""
                    fct_norm = fct_raw.replace("-", ":")
                    lct_raw = row["last_crawl_time"] or fct_raw
                    lct_norm = lct_raw.replace("-", ":")

                    in_interval = bool(fct_norm and since_str < f"{date_str} {fct_norm}" <= now_str)
                    still_on_board = bool(date_str == today_str and latest_today_norm and lct_norm == latest_today_norm)

                    # 既非本区间新增、当前也已下榜的旧热榜不再展示
                    if not in_interval and not still_on_board:
                        continue

                    nid = row["news_item_id"]
                    ranks = rank_map.get(nid) or ([row["rank"]] if row["rank"] else [])
                    first_disp = fct_raw if date_str == today_str else f"{date_str[5:]} {fct_raw}"
                    last_disp = lct_raw if date_str == today_str else f"{date_str[5:]} {lct_raw}"
                    merged_results.append({
                        "tag": row["tag"],
                        "tag_description": row["tag_description"],
                        "tag_priority": row["tag_priority"],
                        "title": row["title"],
                        "source_id": row["source_id"],
                        "source_name": row["source_name"],
                        "url": row["url"],
                        "mobile_url": row["mobile_url"],
                        "rank": row["rank"],
                        "ranks": ranks,
                        "first_time": first_disp,
                        "last_time": last_disp,
                        "count": row["crawl_count"] or 1,
                        "relevance_score": row["relevance_score"],
                        "source_type": "hotlist",
                        "is_interval_new": in_interval,
                    })

                # 查询 RSS AI 筛选命中记录（关联同日 rss.db）
                rss_db = output_dir / "rss" / f"{date_str}.db"
                if self._rss_enabled and rss_db.exists():
                    rconn = sqlite3.connect(str(rss_db))
                    rconn.row_factory = sqlite3.Row

                    rss_map: Dict[int, sqlite3.Row] = {}
                    rss_new_flag_map: Dict[int, bool] = {}
                    for rrow in rconn.execute(
                        """
                        SELECT
                            i.id,
                            i.title,
                            i.feed_id,
                            COALESCE(f.name, i.feed_id) AS feed_name,
                            i.url,
                            i.published_at,
                            i.first_crawl_time,
                            i.last_crawl_time,
                            i.crawl_count
                        FROM rss_items i
                        LEFT JOIN rss_feeds f ON i.feed_id = f.id
                        """
                    ):
                        fct = (rrow["first_crawl_time"] or "").replace("-", ":")
                        in_interval = bool(fct and since_str < f"{date_str} {fct}" <= now_str)
                        # 昨天库仅取跨日区间新增；今天库取全天条目（区间内标 NEW，早间老消息供全天回溯）
                        if in_interval or date_str == today_str:
                            rss_scope_total += 1
                            rss_map[rrow["id"]] = rrow
                            rss_new_flag_map[rrow["id"]] = in_interval
                    rconn.close()

                    if rss_map:
                        rss_filter_rows = conn.execute(
                            """
                            SELECT
                                r.news_item_id,
                                r.relevance_score,
                                t.tag,
                                t.description AS tag_description,
                                t.priority AS tag_priority
                            FROM ai_filter_results r
                            JOIN ai_filter_tags t ON r.tag_id = t.id
                            WHERE r.source_type = 'rss'
                              AND r.status = 'active'
                              AND t.status = 'active'
                              AND t.interests_file = ?
                            """,
                            (effective_interests_file,),
                        ).fetchall()

                        for frow in rss_filter_rows:
                            iid = frow["news_item_id"]
                            item_row = rss_map.get(iid)
                            if not item_row:
                                continue
                            pub_or_crawl = item_row["published_at"] or f"{date_str}T{item_row['first_crawl_time']}:00"
                            merged_results.append({
                                "tag": frow["tag"],
                                "tag_description": frow["tag_description"],
                                "tag_priority": frow["tag_priority"],
                                "title": item_row["title"],
                                "source_id": item_row["feed_id"],
                                "source_name": item_row["feed_name"],
                                "url": item_row["url"],
                                "mobile_url": "",
                                "rank": 0,
                                "ranks": [],
                                "first_time": pub_or_crawl,
                                "last_time": item_row["last_crawl_time"] or "",
                                "count": item_row["crawl_count"] or 1,
                                "relevance_score": frow["relevance_score"],
                                "source_type": "rss",
                                "is_interval_new": rss_new_flag_map.get(iid, False),
                            })

                conn.close()
            except Exception as e:
                print(f"[AI筛选] 读取 {date_str} 区间数据库出错: {e}")

        if not found_any_db:
            return None

        os.environ["TRENDRADAR_INTERVAL_HOTLIST_TOTAL"] = str(hotlist_scope_total)
        os.environ["TRENDRADAR_INTERVAL_RSS_TOTAL"] = str(rss_scope_total)
        os.environ["TRENDRADAR_INTERVAL_QUERY_ACTIVE"] = "1"
        new_cnt = sum(1 for x in merged_results if x.get("is_interval_new"))
        print(f"[AI筛选] 区间混合汇总完成: 总候选 {len(merged_results)} 条 (本时段新增 {new_cnt} 条; 范围原始热榜 {hotlist_scope_total} 条, RSS {rss_scope_total} 条)")
        return merged_results
    # =========================================================================
    # [CUSTOM-INCREMENTAL] 结束
    # =========================================================================

    def run(self, interests_file: Optional[str] = None) -> Optional[AIFilterResult]:
        """
        执行 AI 智能筛选完整流程

        1. 读取兴趣描述文件，计算 hash
        2. 对比数据库 prompt_hash，决定是否重新提取标签
        3. 收集待分类新闻（去重）
        4. 按 batch_size 分组调用 AI 分类
        5. 保存结果
        6. 查询 active 结果，按标签分组返回
        """
        filter_config = self._filter_config

        ai_filter = AIFilter(self._ai_config, filter_config, self.get_time, self._debug)

        configured_interests = interests_file or filter_config.get("INTERESTS_FILE")
        effective_interests_file = configured_interests or "ai_interests.txt"

        if self._debug:
            print(f"[AI筛选][DEBUG] === 配置信息 ===")
            print(f"[AI筛选][DEBUG] 存储后端: {self.storage.backend_name}")
            print(f"[AI筛选][DEBUG] batch_size={filter_config.get('BATCH_SIZE', 200)}, "
                  f"batch_interval={filter_config.get('BATCH_INTERVAL', 5)}")
            print(f"[AI筛选][DEBUG] interests_file={effective_interests_file}")
            print(f"[AI筛选][DEBUG] prompt_file={filter_config.get('PROMPT_FILE', 'prompt.txt')}")
            print(f"[AI筛选][DEBUG] extract_prompt_file={filter_config.get('EXTRACT_PROMPT_FILE', 'extract_prompt.txt')}")

        # 1. 读取兴趣描述
        interests_content = ai_filter.load_interests_content(configured_interests)
        if not interests_content:
            return AIFilterResult(success=False, error="兴趣描述文件为空或不存在")

        current_hash = ai_filter.compute_interests_hash(interests_content, effective_interests_file)

        if self._debug:
            print(f"[AI筛选][DEBUG] 兴趣描述 hash: {current_hash}")
            # print(f"[AI筛选][DEBUG] 兴趣描述内容 ({len(interests_content)} 字符):\n{interests_content}")

        # 2. 开启批量模式
        self.storage.begin_batch()

        # 3. 检查提示词是否变更
        stored_hash = self.storage.get_latest_prompt_hash(interests_file=effective_interests_file)

        if self._debug:
            print(f"[AI筛选][DEBUG] 数据库存储 hash: {stored_hash}")
            print(f"[AI筛选][DEBUG] hash 对比: stored={stored_hash} vs current={current_hash} → {'匹配' if stored_hash == current_hash else '不匹配'}")

        # [CUSTOM-INCREMENTAL] 跨日新库无标签时优先从昨日库继承（无昨日库或 hash 变更则按全新提取）
        if stored_hash is None:
            if self._inherit_yesterday_tags(effective_interests_file, current_hash):
                stored_hash = current_hash

        if stored_hash != current_hash:
            self._handle_tag_update(
                ai_filter, interests_content, current_hash, stored_hash,
                effective_interests_file, filter_config,
            )

        # 获取当前 active 标签
        active_tags = self.storage.get_active_ai_filter_tags(interests_file=effective_interests_file)
        if self._debug:
            print(f"[AI筛选][DEBUG] 从数据库获取 active 标签: {len(active_tags)} 个")
            for t in active_tags:
                print(f"[AI筛选][DEBUG]   id={t['id']} tag={t['tag']} priority={t.get('priority', 9999)} version={t.get('version')} hash={t.get('prompt_hash', '')[:8]}...")

        if not active_tags:
            self.storage.end_batch()
            return AIFilterResult(success=False, error="没有可用的标签")

        print(f"[AI筛选] 使用 {len(active_tags)} 个标签")

        # 4. 收集待分类新闻
        pending_news, pending_rss, all_news, analyzed_hotlist, all_rss, analyzed_rss, freshness_filtered_rss = self._collect_pending_news(effective_interests_file)

        self._print_pending_stats(
            all_news, analyzed_hotlist, pending_news,
            all_rss, analyzed_rss, pending_rss, freshness_filtered_rss,
        )

        # [CUSTOM-INCREMENTAL] 跨日复用昨日已打分/已分析条目，避免 00:00 冷启动重复送 AI
        pending_news, pending_rss = self._inherit_yesterday_classifications(
            pending_news, pending_rss, active_tags, effective_interests_file, current_hash
        )

        total_pending = len(pending_news) + len(pending_rss)
        if total_pending == 0:
            print("[AI筛选] 没有新增新闻需要分类")

        # 5. 批量分类
        total_results, succeeded_news_ids, succeeded_rss_ids = self._classify_batches(
            ai_filter, pending_news, pending_rss, active_tags, interests_content, filter_config,
        )

        # 6. 保存结果
        self._save_results(
            total_results, succeeded_news_ids, succeeded_rss_ids,
            effective_interests_file, current_hash,
        )

        # 7. 结束批量模式
        self.storage.end_batch()

        # 8. 查询并组装返回结果
        # [CUSTOM-INCREMENTAL] incremental 报告窗口下启用跨库区间混合查询，其余时段走原版查询
        os.environ["TRENDRADAR_INTERVAL_QUERY_ACTIVE"] = "0"
        all_results = None
        if os.environ.get("TRENDRADAR_ACTIVE_REPORT_MODE") == "incremental":
            all_results = self._get_interval_ai_filter_results(effective_interests_file)
        if all_results is None:
            all_results = self.storage.get_active_ai_filter_results(interests_file=effective_interests_file)

        if self._debug:
            print(f"[AI筛选][DEBUG] === 最终汇总 ===")
            print(f"[AI筛选][DEBUG] 数据库 active 分类结果: {len(all_results)} 条")
            tag_counts: dict = {}
            for r in all_results:
                tag_name = r.get("tag", "?")
                src_type = r.get("source_type", "?")
                key = f"{tag_name}({src_type})"
                tag_counts[key] = tag_counts.get(key, 0) + 1
            for key, count in sorted(tag_counts.items()):
                print(f"[AI筛选][DEBUG]   {key}: {count} 条")

        return self._build_filter_result(all_results, active_tags, total_pending)

    def _handle_tag_update(
        self,
        ai_filter: AIFilter,
        interests_content: str,
        current_hash: str,
        stored_hash: Optional[str],
        effective_interests_file: str,
        filter_config: Dict,
    ) -> None:
        new_version = self.storage.get_latest_ai_filter_tag_version() + 1
        threshold = filter_config.get("RECLASSIFY_THRESHOLD", 0.6)

        if stored_hash is None:
            print(f"[AI筛选] 首次运行 ({effective_interests_file})，提取标签...")
            tags_data = ai_filter.extract_tags(interests_content)
            if not tags_data:
                self.storage.end_batch()
                raise _TagExtractionError()
            tags_data = _with_ordered_priorities(tags_data, start_priority=1)
            saved_count = self.storage.save_ai_filter_tags(tags_data, new_version, current_hash, interests_file=effective_interests_file)
            print(f"[AI筛选] 已保存 {saved_count} 个标签 (版本 {new_version})")
            return

        old_tags = self.storage.get_active_ai_filter_tags(interests_file=effective_interests_file)
        update_result = ai_filter.update_tags(old_tags, interests_content)

        if update_result is None:
            print(f"[AI筛选] AI 标签更新失败，回退到重新提取")
            tags_data = ai_filter.extract_tags(interests_content)
            if not tags_data:
                self.storage.end_batch()
                raise _TagExtractionError()
            tags_data = _with_ordered_priorities(tags_data, start_priority=1)
            deprecated_count = self.storage.deprecate_all_ai_filter_tags(interests_file=effective_interests_file)
            self.storage.clear_analyzed_news(interests_file=effective_interests_file)
            saved_count = self.storage.save_ai_filter_tags(tags_data, new_version, current_hash, interests_file=effective_interests_file)
            print(f"[AI筛选] 废弃 {deprecated_count} 个旧标签, 保存 {saved_count} 个新标签 (版本 {new_version})")
            return

        change_ratio = update_result["change_ratio"]
        keep_tags = update_result["keep"]
        add_tags = update_result["add"]
        remove_tags = update_result["remove"]

        if self._debug:
            print(f"[AI筛选][DEBUG] AI 标签更新: keep={len(keep_tags)}, add={len(add_tags)}, remove={len(remove_tags)}, change_ratio={change_ratio:.2f}, threshold={threshold:.2f}")

        if change_ratio >= threshold:
            print(f"[AI筛选] 兴趣文件变更: {effective_interests_file} (AI change_ratio={change_ratio:.2f} >= threshold={threshold:.2f} → 全量重分类)")
            tags_data = ai_filter.extract_tags(interests_content)
            if not tags_data:
                self.storage.end_batch()
                raise _TagExtractionError()
            tags_data = _with_ordered_priorities(tags_data, start_priority=1)
            deprecated_count = self.storage.deprecate_all_ai_filter_tags(interests_file=effective_interests_file)
            self.storage.clear_analyzed_news(interests_file=effective_interests_file)
            saved_count = self.storage.save_ai_filter_tags(tags_data, new_version, current_hash, interests_file=effective_interests_file)
            print(f"[AI筛选] 废弃 {deprecated_count} 个旧标签, 保存 {saved_count} 个新标签 (版本 {new_version})")
        else:
            self._apply_incremental_update(
                old_tags, keep_tags, add_tags, remove_tags,
                change_ratio, threshold, new_version, current_hash,
                effective_interests_file,
            )

    def _apply_incremental_update(
        self,
        old_tags, keep_tags, add_tags, remove_tags,
        change_ratio, threshold, new_version, current_hash,
        effective_interests_file,
    ) -> None:
        print(f"[AI筛选] 兴趣文件变更: {effective_interests_file} (AI change_ratio={change_ratio:.2f} < threshold={threshold:.2f} → 增量更新)")
        print(f"[AI筛选]   保留 {len(keep_tags)} 个标签, 新增 {len(add_tags)} 个, 废弃 {len(remove_tags)} 个")

        if remove_tags:
            remove_set = set(remove_tags)
            removed_ids = [t["id"] for t in old_tags if t["tag"] in remove_set]
            if removed_ids:
                self.storage.deprecate_specific_ai_filter_tags(removed_ids)
                if self._debug:
                    print(f"[AI筛选][DEBUG] 废弃标签 IDs: {removed_ids}")

        keep_with_priority = []
        if keep_tags:
            self.storage.update_ai_filter_tag_descriptions(keep_tags, interests_file=effective_interests_file)
            keep_with_priority = _with_ordered_priorities(keep_tags, start_priority=1)
            self.storage.update_ai_filter_tag_priorities(keep_with_priority, interests_file=effective_interests_file)

        if add_tags:
            add_start = keep_with_priority[-1]["priority"] + 1 if keep_with_priority else 1
            add_with_priority = _with_ordered_priorities(add_tags, start_priority=add_start)
            saved_count = self.storage.save_ai_filter_tags(add_with_priority, new_version, current_hash, interests_file=effective_interests_file)
            if self._debug:
                print(f"[AI筛选][DEBUG] 新增保存 {saved_count} 个标签")

        self.storage.update_ai_filter_tags_hash(effective_interests_file, current_hash)

        if add_tags:
            cleared = self.storage.clear_unmatched_analyzed_news(interests_file=effective_interests_file)
            if cleared > 0:
                print(f"[AI筛选]   清除 {cleared} 条不匹配记录，将在新标签下重新分析")

    def _collect_pending_news(self, effective_interests_file: str):
        all_news = self.storage.get_all_news_ids()
        analyzed_hotlist = self.storage.get_analyzed_news_ids("hotlist", interests_file=effective_interests_file)
        pending_news = [n for n in all_news if n["id"] not in analyzed_hotlist]

        pending_rss = []
        freshness_filtered_rss = 0
        all_rss = []
        analyzed_rss = set()

        if self._rss_enabled:
            all_rss = self.storage.get_all_rss_ids()

            fresh_rss = []
            for n in all_rss:
                published_at = n.get("published_at", "")
                feed_id = n.get("source_id", "")
                max_days = self._feed_max_age_map.get(feed_id, self._default_max_age_days)
                if self._freshness_enabled and max_days > 0 and published_at:
                    if not is_within_days(published_at, max_days, self._timezone):
                        freshness_filtered_rss += 1
                        continue
                fresh_rss.append(n)

            analyzed_rss = self.storage.get_analyzed_news_ids("rss", interests_file=effective_interests_file)
            pending_rss = [n for n in fresh_rss if n["id"] not in analyzed_rss]

        return pending_news, pending_rss, all_news, analyzed_hotlist, all_rss, analyzed_rss, freshness_filtered_rss

    def _print_pending_stats(self, all_news, analyzed_hotlist, pending_news, all_rss, analyzed_rss, pending_rss, freshness_filtered_rss):
        hotlist_total = len(all_news)
        hotlist_skipped = len(analyzed_hotlist)
        hotlist_pending = len(pending_news)
        print(f"[AI筛选] 热榜: 总计 {hotlist_total} 条, 已分析跳过 {hotlist_skipped} 条, 本次发送AI分析 {hotlist_pending} 条")
        if self._rss_enabled:
            rss_total = len(all_rss)
            rss_skipped = len(analyzed_rss)
            rss_pending = len(pending_rss)
            freshness_info = f", 新鲜度过滤 {freshness_filtered_rss} 条" if freshness_filtered_rss > 0 else ""
            print(f"[AI筛选] RSS: 总计 {rss_total} 条{freshness_info}, 已分析跳过 {rss_skipped} 条, 本次发送AI分析 {rss_pending} 条")

    def _classify_batches(self, ai_filter, pending_news, pending_rss, active_tags, interests_content, filter_config):
        batch_size = filter_config.get("BATCH_SIZE", 200)
        batch_interval = filter_config.get("BATCH_INTERVAL", 5)
        total_results = []
        batch_count = 0

        succeeded_news_ids = []
        for i in range(0, len(pending_news), batch_size):
            if batch_count > 0 and batch_interval > 0:
                import time
                print(f"[AI筛选] 批次间隔等待 {batch_interval} 秒...")
                time.sleep(batch_interval)
            batch = pending_news[i:i + batch_size]
            titles_for_ai = [
                {"id": n["id"], "title": n["title"], "source": n.get("source_name", "")}
                for n in batch
            ]
            batch_results = ai_filter.classify_batch(titles_for_ai, active_tags, interests_content)
            batch_count += 1
            if batch_results is None:
                print(f"[AI筛选] 热榜批次 {i // batch_size + 1}: {len(batch)} 条 → 分类失败，将在下次运行重试")
                continue
            for r in batch_results:
                r["source_type"] = "hotlist"
            total_results.extend(batch_results)
            succeeded_news_ids.extend(n["id"] for n in batch)
            print(f"[AI筛选] 热榜批次 {i // batch_size + 1}: {len(batch)} 条 → {len(batch_results)} 条匹配")

        succeeded_rss_ids = []
        for i in range(0, len(pending_rss), batch_size):
            if batch_count > 0 and batch_interval > 0:
                import time
                print(f"[AI筛选] 批次间隔等待 {batch_interval} 秒...")
                time.sleep(batch_interval)
            batch = pending_rss[i:i + batch_size]
            titles_for_ai = [
                {"id": n["id"], "title": n["title"], "source": n.get("source_name", "")}
                for n in batch
            ]
            batch_results = ai_filter.classify_batch(titles_for_ai, active_tags, interests_content)
            batch_count += 1
            if batch_results is None:
                print(f"[AI筛选] RSS 批次 {i // batch_size + 1}: {len(batch)} 条 → 分类失败，将在下次运行重试")
                continue
            for r in batch_results:
                r["source_type"] = "rss"
            total_results.extend(batch_results)
            succeeded_rss_ids.extend(n["id"] for n in batch)
            print(f"[AI筛选] RSS 批次 {i // batch_size + 1}: {len(batch)} 条 → {len(batch_results)} 条匹配")

        return total_results, succeeded_news_ids, succeeded_rss_ids

    def _save_results(self, total_results, succeeded_news_ids, succeeded_rss_ids, effective_interests_file, current_hash):
        if total_results:
            saved = self.storage.save_ai_filter_results(total_results)
            print(f"[AI筛选] 保存 {saved} 条分类结果")
            if self._debug and saved != len(total_results):
                print(f"[AI筛选][DEBUG] !! 保存数量不一致: 期望 {len(total_results)}, 实际 {saved}（可能有重复记录被跳过）")

        matched_hotlist_ids = {r["news_item_id"] for r in total_results if r.get("source_type") == "hotlist"}
        matched_rss_ids = {r["news_item_id"] for r in total_results if r.get("source_type") == "rss"}

        if succeeded_news_ids:
            self.storage.save_analyzed_news(
                succeeded_news_ids, "hotlist", effective_interests_file,
                current_hash, matched_hotlist_ids
            )

        if succeeded_rss_ids:
            self.storage.save_analyzed_news(
                succeeded_rss_ids, "rss", effective_interests_file,
                current_hash, matched_rss_ids
            )

        if succeeded_news_ids or succeeded_rss_ids:
            total_analyzed = len(succeeded_news_ids) + len(succeeded_rss_ids)
            total_matched = len(matched_hotlist_ids) + len(matched_rss_ids)
            print(f"[AI筛选] 已记录 {total_analyzed} 条新闻分析状态 (匹配 {total_matched}, 不匹配 {total_analyzed - total_matched})")

    def _build_filter_result(
        self,
        raw_results: List[Dict],
        tags: List[Dict],
        total_processed: int,
    ) -> AIFilterResult:
        tag_priority_map = {}
        for idx, t in enumerate(tags, start=1):
            tag_name = str(t.get("tag", "")).strip() if isinstance(t, dict) else ""
            if not tag_name:
                continue
            try:
                tag_priority_map[tag_name] = int(t.get("priority", idx))
            except (TypeError, ValueError):
                tag_priority_map[tag_name] = idx

        tag_groups: Dict[str, Dict] = {}
        # [CUSTOM-INCREMENTAL] 使用字典按标题去重并支持跨日合并排名轨迹与 is_interval_new 标记
        seen_items: Dict[str, Dict[str, Dict]] = {}

        def _norm_cmp_time(t_val: str) -> str:
            s = str(t_val or "").strip()
            if not s:
                return ""
            if len(s) == 5 and s[2] in ("-", ":"):
                return f"99-99 {s.replace('-', ':')}"
            if " " in s:
                d_part, h_part = s.split(" ", 1)
                return f"{d_part} {h_part.replace('-', ':')}"
            return s.replace("-", ":")

        for r in raw_results:
            tag_name = r["tag"]
            if tag_name not in tag_groups:
                raw_priority = r.get("tag_priority", tag_priority_map.get(tag_name, 9999))
                try:
                    tag_position = int(raw_priority)
                except (TypeError, ValueError):
                    tag_position = 9999
                tag_groups[tag_name] = {
                    "tag": tag_name,
                    "description": r.get("tag_description", ""),
                    "position": tag_position,
                    "count": 0,
                    "items": [],
                }
                seen_items[tag_name] = {}

            title = r["title"]
            dedup_key = (r.get("source_type", "hotlist"), r.get("source_id", ""), title)
            if dedup_key in seen_items[tag_name]:
                # [CUSTOM-INCREMENTAL] 仅对同源同平台跨日记录合并，严格按时间先后维护首尾时间与排名序列
                existing = seen_items[tag_name][dedup_key]
                old_first, new_first = existing.get("first_time", ""), r.get("first_time", "")
                old_last, new_last = existing.get("last_time", ""), r.get("last_time", "")
                new_ranks = [rk for rk in r.get("ranks", []) if rk not in existing["ranks"]]

                if new_first and (not old_first or _norm_cmp_time(new_first) < _norm_cmp_time(old_first)):
                    existing["first_time"] = new_first
                    if new_ranks:
                        existing["ranks"] = new_ranks + existing["ranks"]
                else:
                    if new_ranks:
                        existing["ranks"].extend(new_ranks)

                if new_last and (not old_last or _norm_cmp_time(new_last) > _norm_cmp_time(old_last)):
                    existing["last_time"] = new_last

                existing["count"] = existing.get("count", 1) + r.get("count", 1)
                if r.get("relevance_score", 0) > existing.get("relevance_score", 0):
                    existing["relevance_score"] = r["relevance_score"]
                if r.get("is_interval_new"):
                    existing["is_interval_new"] = True
                continue

            entry = {
                "title": title,
                "source_id": r.get("source_id", ""),
                "source_name": r.get("source_name", ""),
                "url": r.get("url", ""),
                "mobile_url": r.get("mobile_url", ""),
                "rank": r.get("rank", 0),
                "ranks": list(r.get("ranks", [])),
                "first_time": r.get("first_time", ""),
                "last_time": r.get("last_time", ""),
                "count": r.get("count", 1),
                "relevance_score": r.get("relevance_score", 0),
                "source_type": r.get("source_type", "hotlist"),
                "is_interval_new": bool(r.get("is_interval_new", False)),
            }
            seen_items[tag_name][dedup_key] = entry
            tag_groups[tag_name]["items"].append(entry)
            tag_groups[tag_name]["count"] += 1

        if self._priority_sort_enabled:
            sorted_tags = sorted(
                tag_groups.values(),
                key=lambda x: (x.get("position", 9999), -x["count"], x["tag"]),
            )
        else:
            sorted_tags = sorted(
                tag_groups.values(),
                key=lambda x: (-x["count"], x.get("position", 9999), x["tag"]),
            )

        total_matched = sum(t["count"] for t in sorted_tags)

        return AIFilterResult(
            tags=sorted_tags,
            total_matched=total_matched,
            total_processed=total_processed,
            success=True,
        )

    def convert_to_report_data(
        self,
        ai_filter_result: AIFilterResult,
        mode: str = "daily",
        new_titles: Optional[Dict] = None,
        rss_new_urls: Optional[set] = None,
    ) -> tuple:
        """
        将 AI 筛选结果转换为与关键词匹配相同的数据结构

        Returns:
            (hotlist_stats, rss_stats, rss_new_stats)
        """
        hotlist_stats = []
        rss_stats = []
        rss_new_stats = []
        min_score = self._filter_config.get("MIN_SCORE", 0)
        # [CUSTOM-INCREMENTAL] 判定当前是否启用跨库区间混合模式
        interval_active = (
            mode == "incremental"
            and os.environ.get("TRENDRADAR_INTERVAL_QUERY_ACTIVE") == "1"
        )

        latest_time = None
        if mode == "current":
            for tag_data in ai_filter_result.tags:
                for item in tag_data.get("items", []):
                    if item.get("source_type", "hotlist") == "hotlist":
                        last_time = item.get("last_time", "")
                        if last_time and (latest_time is None or last_time > latest_time):
                            latest_time = last_time
            if latest_time:
                print(f"[AI筛选] current 模式：最新时间 {latest_time}，过滤已下榜新闻")

        filtered_count = 0
        for tag_data in ai_filter_result.tags:
            tag_name = tag_data.get("tag", "")
            items = tag_data.get("items", [])
            if not items:
                continue

            hotlist_titles = []
            rss_titles = []

            for item in items:
                source_type = item.get("source_type", "hotlist")

                if mode == "current" and latest_time and source_type == "hotlist":
                    if item.get("last_time", "") != latest_time:
                        filtered_count += 1
                        continue

                if min_score > 0:
                    score = item.get("relevance_score", 0)
                    if score < min_score:
                        continue

                first_time = item.get("first_time", "")
                last_time = item.get("last_time", "")
                if source_type == "rss":
                    if self._freshness_enabled and first_time:
                        feed_id = item.get("source_id", "")
                        max_days = self._feed_max_age_map.get(feed_id, self._default_max_age_days)
                        if max_days > 0 and not is_within_days(first_time, max_days, self._timezone):
                            continue
                    time_display = format_iso_time_friendly(first_time, self._timezone, include_date=True) if first_time else ""
                else:
                    if first_time and last_time and first_time != last_time:
                        first_display = convert_time_for_display(first_time)
                        last_display = convert_time_for_display(last_time)
                        time_display = f"[{first_display} ~ {last_display}]"
                    elif first_time:
                        time_display = convert_time_for_display(first_time)
                    else:
                        time_display = ""

                # [CUSTOM-INCREMENTAL] 混合模式按 is_interval_new 精确区分本时段新增(NEW)与早间延续条目
                if interval_active:
                    is_new = bool(item.get("is_interval_new", False))
                elif source_type == "rss":
                    is_new = False
                    if rss_new_urls:
                        item_url = item.get("url", "")
                        is_new = item_url in rss_new_urls if item_url else False
                else:
                    is_new = False
                    if new_titles:
                        item_source_id = item.get("source_id", "")
                        item_title = item.get("title", "")
                        if item_source_id in new_titles:
                            is_new = item_title in new_titles[item_source_id]

                # [CUSTOM-INCREMENTAL] 仅在原生单次增量模式下过滤非 NEW 条目；混合模式下保留延续在榜热榜与全天 RSS
                if mode == "incremental" and not interval_active and not is_new:
                    continue

                title_entry = {
                    "title": item.get("title", ""),
                    "source_name": item.get("source_name", ""),
                    "url": item.get("url", ""),
                    "mobile_url": item.get("mobile_url", ""),
                    "ranks": item.get("ranks", []),
                    "rank_threshold": self._rank_threshold,
                    "count": item.get("count", 1),
                    "is_new": is_new,
                    "time_display": time_display,
                    "matched_keyword": tag_name,
                }

                if source_type == "rss":
                    rss_titles.append(title_entry)
                else:
                    hotlist_titles.append(title_entry)

            if hotlist_titles:
                # [CUSTOM-INCREMENTAL] 混合模式下将本时段 NEW 热榜排在仍在榜老热榜前面
                if interval_active:
                    hotlist_titles.sort(key=lambda t: (0 if t.get("is_new") else 1))
                if self._max_news > 0:
                    hotlist_titles = hotlist_titles[:self._max_news]
                hotlist_stats.append({
                    "word": tag_name,
                    "count": len(hotlist_titles),
                    "position": tag_data.get("position", 9999),
                    "titles": hotlist_titles,
                })

            if rss_titles:
                # [CUSTOM-INCREMENTAL] 先提取本时段新增(is_new=True)供顶部新增区与 AI 分析，再裁剪全天回溯区
                new_rss_titles = [t for t in rss_titles if t.get("is_new")]
                if interval_active:
                    rss_titles.sort(key=lambda t: (0 if t.get("is_new") else 1))
                if self._max_news > 0:
                    rss_titles = rss_titles[:self._max_news]
                    new_rss_titles = new_rss_titles[:self._max_news]
                rss_stats.append({
                    "word": tag_name,
                    "count": len(rss_titles),
                    "position": tag_data.get("position", 9999),
                    "titles": rss_titles,
                })
                if new_rss_titles:
                    rss_new_stats.append({
                        "word": tag_name,
                        "count": len(new_rss_titles),
                        "position": tag_data.get("position", 9999),
                        "titles": new_rss_titles,
                    })

        if mode == "current" and filtered_count > 0:
            total_kept = sum(s["count"] for s in hotlist_stats)
            print(f"[AI筛选] current 模式：过滤 {filtered_count} 条已下榜新闻，保留 {total_kept} 条当前在榜")

        if min_score > 0:
            hotlist_kept = sum(s["count"] for s in hotlist_stats)
            rss_kept = sum(s["count"] for s in rss_stats)
            total_kept = hotlist_kept + rss_kept
            parts = [f"热榜 {hotlist_kept} 条"]
            if rss_kept > 0:
                parts.append(f"RSS {rss_kept} 条")
            print(f"[AI筛选] 分数过滤：min_score={min_score}，保留 {total_kept} 条 score≥{min_score} ({', '.join(parts)})")

        sort_key_priority = lambda x: (x.get("position", 9999), -x["count"], x["word"])
        sort_key_count = lambda x: (-x["count"], x.get("position", 9999), x["word"])
        sort_key = sort_key_priority if self._priority_sort_enabled else sort_key_count
        hotlist_stats.sort(key=sort_key)
        rss_stats.sort(key=sort_key)
        rss_new_stats.sort(key=sort_key)

        return hotlist_stats, rss_stats, rss_new_stats


class _TagExtractionError(Exception):
    pass


def _with_ordered_priorities(tags: List[Dict], start_priority: int = 1) -> List[Dict]:
    normalized: List[Dict] = []
    priority = start_priority
    for tag_data in tags:
        if not isinstance(tag_data, dict):
            continue
        tag_name = str(tag_data.get("tag", "")).strip()
        if not tag_name:
            continue
        item = dict(tag_data)
        item["tag"] = tag_name
        item["priority"] = priority
        normalized.append(item)
        priority += 1
    return normalized
