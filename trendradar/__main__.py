# coding=utf-8
"""
TrendRadar 主程序

热点新闻聚合与分析工具
支持: python -m trendradar
"""

import argparse
# [CUSTOM-INCREMENTAL] 引入 json 与 re（用于增量游标读写及外文标题过滤）
import json
import os
import re
import webbrowser
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from trendradar.context import AppContext
from trendradar import __version__
from trendradar.core import load_config
from trendradar.core.analyzer import convert_keyword_stats_to_platform_stats
from trendradar.crawler import DataFetcher
from trendradar.storage import convert_crawl_results_to_news_data
from trendradar.utils.time import DEFAULT_TIMEZONE, is_within_days, calculate_days_old, format_iso_time_friendly
from trendradar.ai import AIAnalyzer, AIAnalysisResult
from trendradar.core.scheduler import ResolvedSchedule
from trendradar.commands import check_all_versions, run_doctor, run_test_notification, handle_status_commands
from trendradar.commands.version import _fetch_remote_version, _parse_version



# === 主分析器 ===
class NewsAnalyzer:
    """新闻分析器"""

    # 模式策略定义
    MODE_STRATEGIES = {
        "incremental": {
            "mode_name": "增量模式",
            "description": "增量模式（只关注新增新闻，无新增时不推送）",
            "report_type": "增量分析",
            "should_send_notification": True,
        },
        "current": {
            "mode_name": "当前榜单模式",
            "description": "当前榜单模式（当前榜单匹配新闻 + 新增新闻区域 + 按时推送）",
            "report_type": "当前榜单",
            "should_send_notification": True,
        },
        "daily": {
            "mode_name": "全天汇总模式",
            "description": "全天汇总模式（所有匹配新闻 + 新增新闻区域 + 按时推送）",
            "report_type": "全天汇总",
            "should_send_notification": True,
        },
    }

    def __init__(self, config: Optional[Dict] = None):
        # 使用传入的配置或加载新配置
        if config is None:
            print("正在加载配置...")
            config = load_config()
        print(f"TrendRadar v{__version__} 配置加载完成")
        print(f"监控平台数量: {len(config['PLATFORMS'])}")
        print(f"时区: {config.get('TIMEZONE', DEFAULT_TIMEZONE)}")

        # 创建应用上下文
        self.ctx = AppContext(config)

        self.request_interval = self.ctx.config["REQUEST_INTERVAL"]
        self.report_mode = self.ctx.config["REPORT_MODE"]
        self.frequency_file = None
        self.filter_method = None  # None=使用全局配置 ctx.filter_method
        self.interests_file = None  # None=使用全局配置 ai_filter.interests_file
        self.search_file = None     # None=使用全局配置 web_search.queries_file
        self.rank_threshold = self.ctx.rank_threshold
        self.is_github_actions = os.environ.get("GITHUB_ACTIONS") == "true"
        self.is_docker_container = self._detect_docker_environment()
        self.update_info = None
        self.proxy_url = None
        self._setup_proxy()
        self.data_fetcher = DataFetcher(
            self.proxy_url,
            api_url=self.ctx.config.get("PLATFORMS_API_URL") or None,
        )

        # RSS/平台/联网搜索元数据（用于报告头部展示）
        self._rss_source_total = 0
        self._rss_source_failed = 0
        self._rss_total_count = 0
        self._rss_matched_count = 0
        self._hotlist_total_count = 0
        self._search_topic_total = 0
        self._search_topic_failed = 0
        self._search_total_count = 0
        self._search_matched_count = 0
        self._search_new_count = 0

        # 初始化存储管理器（使用 AppContext）
        self._init_storage_manager()
        # 注意：update_info 由 main() 函数设置，避免重复请求远程版本

    def _init_storage_manager(self) -> None:
        """初始化存储管理器（使用 AppContext）"""
        # 获取数据保留天数（支持环境变量覆盖）
        env_retention = os.environ.get("STORAGE_RETENTION_DAYS", "").strip()
        if env_retention:
            # 环境变量覆盖配置
            self.ctx.config["STORAGE"]["RETENTION_DAYS"] = int(env_retention)

        self.storage_manager = self.ctx.get_storage_manager()
        print(f"存储后端: {self.storage_manager.backend_name}")

        retention_days = self.ctx.config.get("STORAGE", {}).get("RETENTION_DAYS", 0)
        if retention_days > 0:
            print(f"数据保留天数: {retention_days} 天")

    def _detect_docker_environment(self) -> bool:
        """检测是否运行在 Docker 容器中"""
        try:
            if os.environ.get("DOCKER_CONTAINER") == "true":
                return True

            if os.path.exists("/.dockerenv"):
                return True

            return False
        except Exception:
            return False

    def _should_open_browser(self) -> bool:
        """判断是否应该打开浏览器"""
        return not self.is_github_actions and not self.is_docker_container

    def _setup_proxy(self) -> None:
        """设置代理配置"""
        if not self.is_github_actions and self.ctx.config["USE_PROXY"]:
            self.proxy_url = self.ctx.config["DEFAULT_PROXY"]
            print("本地环境，使用代理")
        elif not self.is_github_actions and not self.ctx.config["USE_PROXY"]:
            print("本地环境，未启用代理")
        else:
            print("GitHub Actions环境，不使用代理")

    def _set_update_info_from_config(self) -> None:
        """从已缓存的远程版本设置更新信息（不再重复请求）"""
        try:
            version_url = self.ctx.config.get("VERSION_CHECK_URL", "")
            if not version_url:
                return

            remote_version = _fetch_remote_version(version_url, self.proxy_url)
            if remote_version:
                need_update = _parse_version(__version__) < _parse_version(remote_version)
                if need_update:
                    self.update_info = {
                        "current_version": __version__,
                        "remote_version": remote_version,
                    }
        except Exception as e:
            print(f"版本检查出错: {e}")

    def _get_mode_strategy(self) -> Dict:
        """获取当前模式的策略配置"""
        return self.MODE_STRATEGIES.get(self.report_mode, self.MODE_STRATEGIES["daily"])

    def _has_notification_configured(self) -> bool:
        """检查是否配置了任何通知渠道"""
        cfg = self.ctx.config
        return any(
            [
                cfg["FEISHU_WEBHOOK_URL"],
                cfg["DINGTALK_WEBHOOK_URL"],
                cfg["WEWORK_WEBHOOK_URL"],
                (cfg["TELEGRAM_BOT_TOKEN"] and cfg["TELEGRAM_CHAT_ID"]),
                (
                    cfg["EMAIL_FROM"]
                    and cfg["EMAIL_PASSWORD"]
                    and cfg["EMAIL_TO"]
                ),
                (cfg["NTFY_SERVER_URL"] and cfg["NTFY_TOPIC"]),
                cfg["BARK_URL"],
                cfg["SLACK_WEBHOOK_URL"],
                cfg["GENERIC_WEBHOOK_URL"],
            ]
        )

    def _has_valid_content(
        self, stats: List[Dict], new_titles: Optional[Dict] = None
    ) -> bool:
        """检查是否有有效的新闻内容"""
        if self.report_mode == "incremental":
            # 增量模式：只要有匹配的新闻就推送
            # count_word_frequency 已经确保只处理新增的新闻（包括当天第一次爬取的情况）
            has_matched_news = any(stat["count"] > 0 for stat in stats)
            return has_matched_news
        elif self.report_mode == "current":
            # current模式：只要stats有内容就说明有匹配的新闻
            return any(stat["count"] > 0 for stat in stats)
        else:
            # 当日汇总模式下，检查是否有匹配的频率词新闻或新增新闻
            has_matched_news = any(stat["count"] > 0 for stat in stats)
            has_new_news = bool(
                new_titles and any(len(titles) > 0 for titles in new_titles.values())
            )
            return has_matched_news or has_new_news

    # =========================================================================
    # [CUSTOM-INCREMENTAL] 开始：仅翻译外文 RSS 标题并按原文精确字典回填
    # =========================================================================
    @staticmethod
    def _needs_zh_translation(text: str, target_lang: str) -> bool:
        """判断标题是否需要翻译（目标语言为中文时，已含 >=2 个汉字或无英文字母则跳过）"""
        if not text or not text.strip():
            return False
        lang_norm = (target_lang or "").strip().lower()
        if any(k in lang_norm for k in ("中文", "chinese", "zh")):
            if len(re.findall(r"[\u4e00-\u9fff]", text)) >= 2:
                return False
            if not re.search(r"[A-Za-z]", text):
                return False
        return True

    def _translate_rss_foreign_only(
        self,
        dispatcher,
        rss_items: Optional[List[Dict]],
        rss_new_items: Optional[List[Dict]],
        standalone_data: Optional[Dict],
        display_regions: Dict,
        target_lang: str,
    ) -> Tuple[Optional[List[Dict]], Optional[List[Dict]], Optional[Dict]]:
        """
        对 rss_items 和 rss_new_items 合并去重并过滤纯中文标题，仅将唯一外文标题发送给 AI 翻译，
        返回后按 {原文: 译文} 字典精确回填，不依赖列表下标顺序，中文标题原位保留。
        """
        total_rss_entries = 0
        unique_foreign: List[str] = []
        seen_foreign = set()

        for group_list in (rss_items, rss_new_items):
            if not group_list:
                continue
            for group in group_list:
                for entry in group.get("titles", []):
                    total_rss_entries += 1
                    orig = entry.get("title", "")
                    if orig and orig not in seen_foreign and self._needs_zh_translation(orig, target_lang):
                        seen_foreign.add(orig)
                        unique_foreign.append(orig)

        if not unique_foreign:
            if total_rss_entries > 0:
                print(f"[翻译] RSS 共 {total_rss_entries} 条均为中文，跳过 AI 翻译以节省 Token")
            # 若独立展示区启用仍按原流程处理 standalone_data
            if standalone_data and display_regions.get("STANDALONE", False):
                _, _, _, standalone_data = dispatcher.translate_content(
                    report_data={"stats": [], "new_titles": []},
                    rss_items=None,
                    rss_new_items=None,
                    standalone_data=standalone_data,
                    display_regions=display_regions,
                )
            return rss_items, rss_new_items, standalone_data

        skipped_cnt = total_rss_entries - len(unique_foreign)
        print(
            f"[翻译] RSS 去重并跳过中文后：仅发送 {len(unique_foreign)} 条外文标题"
            f"（已跳过 {skipped_cnt} 条中文/重复标题）"
        )

        # 构造精简外文包交由原版翻译器执行
        fake_rss = [{
            "word": "__foreign_rss__",
            "count": len(unique_foreign),
            "titles": [{"title": t} for t in unique_foreign],
        }]
        _, translated_fake_rss, _, standalone_data = dispatcher.translate_content(
            report_data={"stats": [], "new_titles": []},
            rss_items=fake_rss,
            rss_new_items=None,
            standalone_data=standalone_data,
            display_regions=display_regions,
        )

        # 按精确原文键建立映射字典，绝不按包含中文的下标回填
        trans_map: Dict[str, str] = {}
        if translated_fake_rss and translated_fake_rss[0].get("titles"):
            translated_entries = translated_fake_rss[0]["titles"]
            if len(translated_entries) == len(unique_foreign):
                for orig, item in zip(unique_foreign, translated_entries):
                    new_t = item.get("title", "")
                    if new_t and new_t != orig:
                        trans_map[orig] = new_t

        if trans_map:
            for group_list in (rss_items, rss_new_items):
                if not group_list:
                    continue
                for group in group_list:
                    for entry in group.get("titles", []):
                        orig = entry.get("title", "")
                        if orig in trans_map:
                            entry["title"] = trans_map[orig]

        return rss_items, rss_new_items, standalone_data

    def _cluster_dedup_groups(
        self,
        hotlist_groups: Optional[List[Dict]],
        rss_groups: Optional[List[Dict]],
        label: str = "主列表",
        sync_target_rss: Optional[List[Dict]] = None,
        skip_if_all_in_urls: Optional[set] = None,
    ) -> Tuple[Optional[List[Dict]], Optional[List[Dict]]]:
        """
        调用 AI 对同一标签内的候选标题做语义聚类去重（不修改数据库）：
        - 合并跨时段、跨语种的同一事件，以及盘中连续行情阶梯报点
        - 采用模式 B：保留信息最全/最新的一条，将被合并条目的来源拼接到角标（如 财联社 · 华尔街见闻）
        """
        ai_config = self.ctx.config.get("AI", {})
        if not ai_config.get("API_KEY"):
            return hotlist_groups, rss_groups

        id_to_ref: Dict[int, Tuple[str, str, Dict]] = {}
        prompt_lines: List[str] = []
        seq = 1

        for sec_code, sec_name, groups in (
            ("H", "热榜", hotlist_groups),
            ("R", "RSS", rss_groups),
        ):
            if not groups:
                continue
            for grp in groups:
                tag = grp.get("word", "")
                titles = grp.get("titles", [])
                if len(titles) < 2:
                    continue
                # 若全天回溯区某标签下所有条目均已在“本时段新增”中完成过聚类，直接跳过二次请求
                if sec_code == "R" and skip_if_all_in_urls is not None:
                    if all((t.get("url") or t.get("title")) in skip_if_all_in_urls for t in titles):
                        continue
                prompt_lines.append(f"\n### [{sec_code}] {tag}")
                for entry in titles:
                    id_to_ref[seq] = (sec_code, tag, entry)
                    src = entry.get("source_name", "")
                    t_str = entry.get("time_display", "")
                    title = entry.get("title", "")
                    meta = f"[{src}]" if src else ""
                    if t_str:
                        meta += f"({t_str})"
                    prompt_lines.append(f"[{seq}] {meta} {title}")
                    seq += 1

        if not id_to_ref:
            return hotlist_groups, rss_groups

        try:
            from trendradar.ai.client import AIClient

            client = AIClient(ai_config)
            messages = [
                {
                    "role": "system",
                    "content": (
                        "你是新闻去重助手。请检查同一分组（相同 ### [H/R] 标签）下的标题，找出重复报道：\n"
                        "1. 同一事件的多源/多时段改写（如多家媒体报道同一家公司的同一笔收购、同一项发布）；\n"
                        "2. 同一交易品种在盘中的连续行情阶梯报点（如现货黄金/白银/原油/期指在几小时内连续突破多个点位或涨跌幅快报）。\n"
                        "规则：\n"
                        "- 严禁跨分组（不同 ### 标题之间）合并；\n"
                        "- 每组重复中选择【时间最新】且【信息最完整】的一条作为 keep，其余放入 merge；\n"
                        "- 没有重复的条目不要输出；\n"
                        "- 严格只返回 JSON 数组，格式：[{\"keep\": 2, \"merge\": [1, 4]}]，无重复则返回 []。"
                    ),
                },
                {
                    "role": "user",
                    "content": "请对以下同标签新闻进行语义去重：\n" + "\n".join(prompt_lines),
                },
            ]
            raw_resp = client.chat(messages)
            if not raw_resp or not raw_resp.strip():
                return hotlist_groups, rss_groups

            json_str = raw_resp.strip()
            if "```json" in json_str:
                json_str = json_str.split("```json", 1)[1].split("```", 1)[0].strip()
            elif "```" in json_str:
                json_str = json_str.split("```", 2)[1].strip()

            clusters = None
            try:
                clusters = json.loads(json_str)
            except Exception:
                from json_repair import repair_json
                clusters = repair_json(json_str, return_objects=True)

            if not isinstance(clusters, list):
                return hotlist_groups, rss_groups

            def _entry_earliest_key(ent: Dict) -> str:
                pub = str(ent.get("published_at") or "").strip().replace("T", " ")
                if pub:
                    return pub
                td = str(ent.get("time_display") or "").strip()
                m_full = re.match(r"^(\d{2}-\d{2})\s+(\d{2})[-:](\d{2})", td)
                if m_full:
                    return f"{m_full.group(1)} {m_full.group(2)}:{m_full.group(3)}"
                m_hm = re.match(r"^(\d{2})[-:](\d{2})", td)
                if m_hm:
                    return f"99-99 {m_hm.group(1)}:{m_hm.group(2)}"
                ft = str(ent.get("first_time") or "").strip().replace("-", ":")
                return f"99-99 {ft}" if ft else "99-99 99:99"

            dropped_entries = set()
            merged_count = 0
            merge_logs: List[str] = []

            for item in clusters:
                if not isinstance(item, dict):
                    continue
                keep_id = item.get("keep")
                merge_ids = item.get("merge", [])
                if keep_id not in id_to_ref or not isinstance(merge_ids, list):
                    continue

                k_sec, k_tag, k_entry = id_to_ref[keep_id]
                if id(k_entry) in dropped_entries:
                    continue

                k_orig_src = k_entry.get("source_name", "")
                k_title = k_entry.get("title", "")

                # 记录各来源的最早出现时间，使先发平台排在角标最前面
                src_earliest: Dict[str, str] = {}
                k_time = _entry_earliest_key(k_entry)
                for s in k_orig_src.split(" · "):
                    s_clean = s.strip()
                    if s_clean:
                        src_earliest[s_clean] = k_time

                merged_items_desc: List[str] = []
                for mid in merge_ids:
                    if mid == keep_id or mid not in id_to_ref:
                        continue
                    m_sec, m_tag, m_entry = id_to_ref[mid]
                    # 严格校验必须属于同一分区且同一标签，防止越界合并
                    if (m_sec, m_tag) != (k_sec, k_tag) or id(m_entry) in dropped_entries:
                        continue

                    m_src = m_entry.get("source_name", "")
                    m_time = _entry_earliest_key(m_entry)
                    for s in m_src.split(" · "):
                        s_clean = s.strip()
                        if s_clean:
                            if s_clean not in src_earliest or m_time < src_earliest[s_clean]:
                                src_earliest[s_clean] = m_time

                    # if m_entry.get("is_new"):
                    #    k_entry["is_new"] = True

                    merged_items_desc.append(f"[{m_src}] {m_entry.get('title', '')}")
                    dropped_entries.add(id(m_entry))
                    merged_count += 1

                if src_earliest:
                    ordered_sources = sorted(src_earliest.keys(), key=lambda s: src_earliest[s])
                    k_entry["source_name"] = " · ".join(ordered_sources)

                if merged_items_desc:
                    sec_label = "热榜" if k_sec == "H" else "RSS"
                    merge_logs.append(
                        f"[去重]   └─ [{sec_label}-{k_tag}] 保留: [{k_orig_src}] {k_title} <= 合并: {' ; '.join(merged_items_desc)}"
                    )

            if merged_count > 0:
                dropped_rss_keys = set()
                for groups in (hotlist_groups, rss_groups):
                    if not groups:
                        continue
                    cleaned_groups = []
                    for grp in groups:
                        new_titles = []
                        for t in grp.get("titles", []):
                            if id(t) in dropped_entries:
                                if groups is rss_groups:
                                    dropped_rss_keys.add((grp.get("word", ""), t.get("url") or t.get("title", "")))
                            else:
                                new_titles.append(t)
                        if new_titles:
                            grp["titles"] = new_titles
                            grp["count"] = len(new_titles)
                            cleaned_groups.append(grp)
                    groups[:] = cleaned_groups

                # 同步从全天回溯区移除第一遍已合并的重复 RSS 条目
                if sync_target_rss and dropped_rss_keys:
                    synced_groups = []
                    for grp in sync_target_rss:
                        tag = grp.get("word", "")
                        kept = [
                            t for t in grp.get("titles", [])
                            if (tag, t.get("url") or t.get("title", "")) not in dropped_rss_keys
                        ]
                        if kept:
                            grp["titles"] = kept
                            grp["count"] = len(kept)
                            synced_groups.append(grp)
                    sync_target_rss[:] = synced_groups

                print(f"[去重] AI 同标签语义聚类 ({label})：合并 {merged_count} 条重复/刷屏快讯")
                for log_line in merge_logs:
                    print(log_line)

        except Exception as e:
            print(f"[去重] AI 语义聚类异常（已跳过，保留原列表）: {e}")

        return hotlist_groups, rss_groups
    # =========================================================================
    # [CUSTOM-INCREMENTAL] 结束
    # =========================================================================

    def _prepare_ai_analysis_data(
        self,
        ai_mode: str,
        current_results: Optional[Dict] = None,
        current_id_to_name: Optional[Dict] = None,
    ) -> Tuple[List[Dict], Optional[Dict]]:
        """
        为 AI 分析准备指定模式的数据

        Args:
            ai_mode: AI 分析模式 (daily/current/incremental)
            current_results: 当前抓取的结果（用于 incremental 模式）
            current_id_to_name: 当前的平台映射（用于 incremental 模式）

        Returns:
            Tuple[stats, id_to_name]: 统计数据和平台映射
        """
        try:
            word_groups, filter_words, global_filters = self.ctx.load_frequency_words(self.frequency_file)

            if ai_mode == "incremental":
                # incremental 模式：使用当前抓取的数据
                if not current_results or not current_id_to_name:
                    print("[AI] incremental 模式需要当前抓取数据，但未提供")
                    return [], None

                # 准备当前时间信息
                time_info = self.ctx.format_time()
                title_info = self._prepare_current_title_info(current_results, time_info)

                # 检测新增标题
                new_titles = self.ctx.detect_new_titles(list(current_results.keys()))

                # 统计计算
                stats, _ = self.ctx.count_frequency(
                    current_results,
                    word_groups,
                    filter_words,
                    current_id_to_name,
                    title_info,
                    new_titles,
                    mode="incremental",
                    global_filters=global_filters,
                    quiet=True,
                )

                # 如果是 platform 模式，转换数据结构
                if self.ctx.display_mode == "platform" and stats:
                    stats = convert_keyword_stats_to_platform_stats(
                        stats,
                        self.ctx.weight_config,
                        self.ctx.rank_threshold,
                    )

                return stats, current_id_to_name

            elif ai_mode in ["daily", "current"]:
                # 加载历史数据
                analysis_data = self._load_analysis_data(quiet=True)
                if not analysis_data:
                    print(f"[AI] 无法加载历史数据用于 {ai_mode} 模式分析")
                    return [], None

                (
                    all_results,
                    id_to_name,
                    title_info,
                    new_titles,
                    _,
                    _,
                    _,
                ) = analysis_data

                # 统计计算
                stats, _ = self.ctx.count_frequency(
                    all_results,
                    word_groups,
                    filter_words,
                    id_to_name,
                    title_info,
                    new_titles,
                    mode=ai_mode,
                    global_filters=global_filters,
                    quiet=True,
                )

                # 如果是 platform 模式，转换数据结构
                if self.ctx.display_mode == "platform" and stats:
                    stats = convert_keyword_stats_to_platform_stats(
                        stats,
                        self.ctx.weight_config,
                        self.ctx.rank_threshold,
                    )

                return stats, id_to_name
            else:
                print(f"[AI] 未知的 AI 模式: {ai_mode}")
                return [], None

        except Exception as e:
            print(f"[AI] 准备 {ai_mode} 模式数据时出错: {e}")
            if self.ctx.config.get("DEBUG", False):
                import traceback
                traceback.print_exc()
            return [], None

    def _run_ai_analysis(
        self,
        stats: List[Dict],
        rss_items: Optional[List[Dict]],
        mode: str,
        report_type: str,
        id_to_name: Optional[Dict],
        current_results: Optional[Dict] = None,
        schedule: ResolvedSchedule = None,
        standalone_data: Optional[Dict] = None,
        search_items: Optional[List[Dict]] = None,
    ) -> Optional[AIAnalysisResult]:
        """执行 AI 分析"""
        analysis_config = self.ctx.config.get("AI_ANALYSIS", {})
        if not analysis_config.get("ENABLED", False):
            return None

        # 调度系统决策
        if not schedule.analyze:
            print("[AI] 调度器: 当前时间段不执行 AI 分析")
            return None

        if schedule.once_analyze and schedule.period_key:
            scheduler = self.ctx.create_scheduler()
            date_str = self.ctx.format_date()
            if scheduler.already_executed(schedule.period_key, "analyze", date_str):
                print(f"[AI] 调度器: 时间段 {schedule.period_name or schedule.period_key} 今天已分析过，跳过")
                return None
            else:
                print(f"[AI] 调度器: 时间段 {schedule.period_name or schedule.period_key} 今天首次分析")

        print("[AI] 正在进行 AI 分析...")
        try:
            ai_config = self.ctx.config.get("AI", {})
            debug_mode = self.ctx.config.get("DEBUG", False)
            analyzer = AIAnalyzer(ai_config, analysis_config, self.ctx.get_time, debug=debug_mode)

            # 确定 AI 分析使用的模式
            ai_mode_config = analysis_config.get("MODE", "follow_report")
            if ai_mode_config == "follow_report":
                # 跟随推送报告模式
                ai_mode = mode
                ai_stats = stats
                ai_id_to_name = id_to_name
            elif ai_mode_config in ["daily", "current", "incremental"]:
                # 使用独立配置的模式，需要重新准备数据
                ai_mode = ai_mode_config
                if ai_mode != mode:
                    print(f"[AI] 使用独立分析模式: {ai_mode} (推送模式: {mode})")
                    print(f"[AI] 正在准备 {ai_mode} 模式的数据...")

                    # 根据 AI 模式重新准备数据
                    ai_stats, ai_id_to_name = self._prepare_ai_analysis_data(
                        ai_mode, current_results, id_to_name
                    )
                    if not ai_stats:
                        print(f"[AI] 警告: 无法准备 {ai_mode} 模式的数据，回退到推送模式数据")
                        ai_stats = stats
                        ai_id_to_name = id_to_name
                        ai_mode = mode
                else:
                    ai_stats = stats
                    ai_id_to_name = id_to_name
            else:
                # 配置错误，回退到跟随模式
                print(f"[AI] 警告: 无效的 ai_analysis.mode 配置 '{ai_mode_config}'，使用推送模式 '{mode}'")
                ai_mode = mode
                ai_stats = stats
                ai_id_to_name = id_to_name

            # 提取平台列表
            platforms = list(ai_id_to_name.values()) if ai_id_to_name else []

            # 提取关键词列表
            keywords = [s.get("word", "") for s in ai_stats if s.get("word")] if ai_stats else []

            # 确定报告类型
            if ai_mode != mode:
                # 根据 AI 模式确定报告类型
                ai_report_type = {
                    "daily": "当日汇总",
                    "current": "当前榜单",
                    "incremental": "增量更新"
                }.get(ai_mode, report_type)
            else:
                ai_report_type = report_type

            # 独立 AI 模式（ai_mode != 推送 mode）下，rss_items/standalone_data/search_items 仍是推送 mode 的数据，
            # 与 ai_mode 的热榜 ai_stats 不同源。为避免时间窗错配的数据误导分析，独立模式下不向 AI
            # 传入 RSS/独立展示区/联网搜索，使其专注于 ai_mode 的热榜分析（同 mode 时正常传入）。
            ai_rss_stats = rss_items if ai_mode == mode else None
            ai_standalone = standalone_data if ai_mode == mode else None
            ai_search_stats = search_items if ai_mode == mode else None
            if ai_mode != mode and (rss_items or standalone_data or search_items):
                print(f"[AI] 独立分析模式（{ai_mode}）：RSS/独立展示区/联网搜索与推送模式（{mode}）不同源，本次分析仅聚焦热榜")

            result = analyzer.analyze(
                stats=ai_stats,
                rss_stats=ai_rss_stats,
                search_stats=ai_search_stats,
                report_mode=ai_mode,
                report_type=ai_report_type,
                platforms=platforms,
                keywords=keywords,
                standalone_data=ai_standalone,
            )

            # 设置 AI 分析使用的模式
            if result.success:
                result.ai_mode = ai_mode
                if result.error:
                    # 成功但有警告（如 JSON 解析问题但使用了原始文本）
                    print(f"[AI] 分析完成（有警告: {result.error}）")
                else:
                    print("[AI] 分析完成")

                # 记录 AI 分析
                if schedule.once_analyze and schedule.period_key:
                    scheduler = self.ctx.create_scheduler()
                    date_str = self.ctx.format_date()
                    scheduler.record_execution(schedule.period_key, "analyze", date_str)
            elif result.skipped:
                print(f"[AI] {result.error}")
            else:
                print(f"[AI] 分析失败: {result.error}")

            return result
        except Exception as e:
            import traceback
            error_type = type(e).__name__
            error_msg = str(e)
            # 截断过长的错误消息
            if len(error_msg) > 200:
                error_msg = error_msg[:200] + "..."
            print(f"[AI] 分析出错 ({error_type}): {error_msg}")
            # 详细错误日志到 stderr
            import sys
            print(f"[AI] 详细错误堆栈:", file=sys.stderr)
            traceback.print_exc(file=sys.stderr)
            return AIAnalysisResult(success=False, error=f"{error_type}: {error_msg}")

    def _load_analysis_data(
        self,
        quiet: bool = False,
    ) -> Optional[Tuple[Dict, Dict, Dict, Dict, List, List]]:
        """统一的数据加载和预处理，使用当前监控平台列表过滤历史数据"""
        try:
            # 获取当前配置的监控平台ID列表
            current_platform_ids = self.ctx.platform_ids
            if not quiet:
                print(f"当前监控平台: {current_platform_ids}")

            all_results, id_to_name, title_info = self.ctx.read_today_titles(
                current_platform_ids, quiet=quiet
            )

            if not all_results:
                print("没有找到当天的数据")
                return None

            total_titles = sum(len(titles) for titles in all_results.values())
            if not quiet:
                print(f"读取到 {total_titles} 个标题（已按当前监控平台过滤）")

            new_titles = self.ctx.detect_new_titles(current_platform_ids, quiet=quiet)
            word_groups, filter_words, global_filters = self.ctx.load_frequency_words(self.frequency_file)

            return (
                all_results,
                id_to_name,
                title_info,
                new_titles,
                word_groups,
                filter_words,
                global_filters,
            )
        except Exception as e:
            print(f"数据加载失败: {e}")
            return None

    def _prepare_current_title_info(self, results: Dict, time_info: str) -> Dict:
        """从当前抓取结果构建标题信息"""
        title_info = {}
        for source_id, titles_data in results.items():
            title_info[source_id] = {}
            for title, title_data in titles_data.items():
                ranks = title_data.get("ranks", [])
                url = title_data.get("url", "")
                mobile_url = title_data.get("mobileUrl", "")

                title_info[source_id][title] = {
                    "first_time": time_info,
                    "last_time": time_info,
                    "count": 1,
                    "ranks": ranks,
                    "url": url,
                    "mobileUrl": mobile_url,
                }
        return title_info

    def _prepare_standalone_data(
        self,
        results: Dict,
        id_to_name: Dict,
        title_info: Optional[Dict] = None,
        rss_items: Optional[List[Dict]] = None,
    ) -> Optional[Dict]:
        """
        从原始数据中提取独立展示区数据

        纯数据准备方法，不检查 display.regions.standalone 开关。
        各消费者自行决定是否使用：
        - AI 分析：由 ai.include_standalone 控制（在 _run_ai_analysis 层门控）
        - HTML 报告 / 邮件：由 display.regions.standalone 控制（在 HTML 生成前过滤）
        - Webhook 推送：由 display.regions.standalone 控制（在 dispatcher 层门控）

        Args:
            results: 原始爬取结果 {platform_id: {title: title_data}}
            id_to_name: 平台 ID 到名称的映射
            title_info: 标题元信息（含排名历史、时间等）
            rss_items: RSS 条目列表

        Returns:
            独立展示数据字典，如果未配置数据源返回 None
        """
        display_config = self.ctx.config.get("DISPLAY", {})
        standalone_config = display_config.get("STANDALONE", {})

        platform_ids = standalone_config.get("PLATFORMS", [])
        rss_feed_ids = standalone_config.get("RSS_FEEDS", [])
        max_items = standalone_config.get("MAX_ITEMS", 20)

        if not platform_ids and not rss_feed_ids:
            return None

        standalone_data = {
            "platforms": [],
            "rss_feeds": [],
        }

        # 找出最新批次时间（类似 current 模式的过滤逻辑）
        latest_time = None
        if title_info:
            for source_titles in title_info.values():
                for title_data in source_titles.values():
                    last_time = title_data.get("last_time", "")
                    if last_time:
                        if latest_time is None or last_time > latest_time:
                            latest_time = last_time

        # 提取热榜平台数据
        for platform_id in platform_ids:
            if platform_id not in results:
                continue

            platform_name = id_to_name.get(platform_id, platform_id)
            platform_titles = results[platform_id]

            items = []
            for title, title_data in platform_titles.items():
                # 获取元信息（如果有 title_info）
                meta = {}
                if title_info and platform_id in title_info and title in title_info[platform_id]:
                    meta = title_info[platform_id][title]

                # 只保留当前在榜的话题（last_time 等于最新时间）
                if latest_time and meta:
                    if meta.get("last_time") != latest_time:
                        continue

                # 使用当前热榜的排名数据（title_data）进行排序
                # title_data 包含的是爬虫返回的当前排名，用于保证独立展示区的顺序与热榜一致
                current_ranks = title_data.get("ranks", [])
                current_rank = current_ranks[-1] if current_ranks else 0

                # 用于显示的排名范围：合并历史排名和当前排名
                historical_ranks = meta.get("ranks", []) if meta else []
                # 合并去重，保持顺序
                all_ranks = historical_ranks.copy()
                for rank in current_ranks:
                    if rank not in all_ranks:
                        all_ranks.append(rank)
                display_ranks = all_ranks if all_ranks else current_ranks

                item = {
                    "title": title,
                    "url": title_data.get("url", ""),
                    "mobileUrl": title_data.get("mobileUrl", ""),
                    "rank": current_rank,  # 用于排序的当前排名
                    "ranks": display_ranks,  # 用于显示的排名范围（历史+当前）
                    "first_time": meta.get("first_time", ""),
                    "last_time": meta.get("last_time", ""),
                    "count": meta.get("count", 1),
                    "rank_timeline": meta.get("rank_timeline", []),
                }
                items.append(item)

            # 按当前排名排序
            items.sort(key=lambda x: x["rank"] if x["rank"] > 0 else 9999)

            # 限制条数
            if max_items > 0:
                items = items[:max_items]

            if items:
                standalone_data["platforms"].append({
                    "id": platform_id,
                    "name": platform_name,
                    "items": items,
                })

        # 提取 RSS 数据
        if rss_items and rss_feed_ids:
            # 按 feed_id 分组
            feed_items_map = {}
            for item in rss_items:
                feed_id = item.get("feed_id", "")
                if feed_id in rss_feed_ids:
                    if feed_id not in feed_items_map:
                        feed_items_map[feed_id] = {
                            "name": item.get("feed_name", feed_id),
                            "items": [],
                        }
                    feed_items_map[feed_id]["items"].append({
                        "title": item.get("title", ""),
                        "url": item.get("url", ""),
                        "published_at": item.get("published_at", ""),
                        "author": item.get("author", ""),
                    })

            # 限制条数并添加到结果
            for feed_id in rss_feed_ids:
                if feed_id in feed_items_map:
                    feed_data = feed_items_map[feed_id]
                    items = feed_data["items"]
                    if max_items > 0:
                        items = items[:max_items]
                    if items:
                        standalone_data["rss_feeds"].append({
                            "id": feed_id,
                            "name": feed_data["name"],
                            "items": items,
                        })

        # 如果没有任何数据，返回 None
        if not standalone_data["platforms"] and not standalone_data["rss_feeds"]:
            return None

        return standalone_data

    def _run_analysis_pipeline(
        self,
        data_source: Dict,
        mode: str,
        title_info: Dict,
        new_titles: Dict,
        word_groups: List[Dict],
        filter_words: List[str],
        id_to_name: Dict,
        failed_ids: Optional[List] = None,
        global_filters: Optional[List[str]] = None,
        quiet: bool = False,
        rss_items: Optional[List[Dict]] = None,
        rss_new_items: Optional[List[Dict]] = None,
        search_items: Optional[List[Dict]] = None,
        search_new_items: Optional[List[Dict]] = None,
        standalone_data: Optional[Dict] = None,
        schedule: ResolvedSchedule = None,
        rss_new_urls: Optional[set] = None,
    ) -> Tuple[List[Dict], Optional[str], Optional[AIAnalysisResult], Optional[List[Dict]], Optional[Dict], Optional[List[Dict]], Optional[List[Dict]], Optional[List[Dict]]]:
        """统一的分析流水线：数据处理 → 统计计算（关键词/AI筛选）→ AI分析 → HTML生成"""

        # 根据筛选策略选择数据处理方式
        if self.filter_method == "ai" and (data_source or rss_items):
            # === AI 筛选策略 ===
            print("[筛选] 使用 AI 智能筛选策略")
            # [CUSTOM-INCREMENTAL] 透传当前报告模式供 filter_pipeline 判断是否触发跨库区间查询
            os.environ["TRENDRADAR_ACTIVE_REPORT_MODE"] = mode
            ai_filter_result = self.ctx.run_ai_filter(interests_file=self.interests_file)

            if ai_filter_result and ai_filter_result.success:
                print(f"[筛选] AI 筛选完成: {ai_filter_result.total_matched} 条匹配, {len(ai_filter_result.tags)} 个标签")
                # 转换为与关键词匹配相同的数据结构
                stats, ai_rss_stats, ai_rss_new_stats = self.ctx.convert_ai_filter_to_report_data(
                    ai_filter_result, mode=mode,
                    new_titles=new_titles, rss_new_urls=rss_new_urls,
                )
                total_titles = sum(len(titles) for titles in data_source.values())
                # [CUSTOM-INCREMENTAL] 跨库查询激活时同步修正报告顶部的热榜与 RSS 原始分母统计
                if os.environ.get("TRENDRADAR_INTERVAL_QUERY_ACTIVE") == "1":
                    interval_hot = int(os.environ.get("TRENDRADAR_INTERVAL_HOTLIST_TOTAL", "0") or 0)
                    interval_rss = int(os.environ.get("TRENDRADAR_INTERVAL_RSS_TOTAL", "0") or 0)
                    if interval_hot > 0:
                        total_titles = interval_hot
                    if interval_rss > 0:
                        self._rss_total_count = interval_rss

                # AI 筛选成功：无条件用 AI 结果替换 RSS 主区与新增区
                rss_items = ai_rss_stats
                rss_new_items = ai_rss_new_stats
            else:
                # AI 筛选失败，回退到关键词匹配
                error_msg = ai_filter_result.error if ai_filter_result else "未知错误"
                print(f"[筛选] AI 筛选失败: {error_msg}，回退到关键词匹配")
                stats, total_titles = self.ctx.count_frequency(
                    data_source, word_groups, filter_words,
                    id_to_name, title_info, new_titles,
                    mode=mode, global_filters=global_filters, quiet=quiet,
                )
        elif data_source:
            # === 关键词匹配策略（默认）===
            stats, total_titles = self.ctx.count_frequency(
                data_source, word_groups, filter_words,
                id_to_name, title_info, new_titles,
                mode=mode, global_filters=global_filters, quiet=quiet,
            )
        else:
            stats, total_titles = [], 0

        self._hotlist_total_count = total_titles

        # 如果是 platform 模式，转换数据结构
        if self.ctx.display_mode == "platform" and stats:
            stats = convert_keyword_stats_to_platform_stats(
                stats,
                self.ctx.weight_config,
                self.ctx.rank_threshold,
            )

        # [CUSTOM-INCREMENTAL] 判断当前是否为静默采集时段（既不做 AI 分析也不推送）
        is_silent_collect = bool(schedule is not None and not schedule.analyze and not schedule.push)

        # 1. 翻译 RSS、独立展示区与联网搜索内容（静默采集时段跳过；正式出报时段先翻译再聚类与分析）
        trans_config = self.ctx.config.get("AI_TRANSLATION", {})
        translate_report_func = None  # 供 HTML 翻译热榜 report_data（在过滤之后翻译）
        if trans_config.get("ENABLED", False) and is_silent_collect:
            print("[翻译] 调度器: 静默采集时段，跳过 AI 翻译以节省 Token")
        elif trans_config.get("ENABLED", False):
            dispatcher = self.ctx.create_notification_dispatcher()
            display_regions = self.ctx.config.get("DISPLAY", {}).get("REGIONS", {})
            # [CUSTOM-INCREMENTAL] 仅将去重后的外文 RSS 标题发送给 AI，并按原文键精确回填
            rss_items, rss_new_items, standalone_data = self._translate_rss_foreign_only(
                dispatcher=dispatcher,
                rss_items=rss_items,
                rss_new_items=rss_new_items,
                standalone_data=standalone_data,
                display_regions=display_regions,
                target_lang=trans_config.get("LANGUAGE", "中文"),
            )
            if search_items or search_new_items:
                search_items, search_new_items = dispatcher.translate_search_items(
                    search_items=search_items,
                    search_new_items=search_new_items,
                    display_regions=display_regions,
                )

            def translate_report_func(rd, _d=dispatcher, _r=display_regions, _tc=trans_config):
                if _tc.get("SCOPE", {}).get("HOTLIST", False):
                    target_lang = _tc.get("LANGUAGE", "中文")
                    unique_foreign = []
                    seen_foreign = set()
                    for section_key in ("stats", "new_titles"):
                        for grp in rd.get(section_key) or []:
                            for entry in grp.get("titles") or []:
                                orig = entry.get("title", "")
                                if orig and orig not in seen_foreign and self._needs_zh_translation(orig, target_lang):
                                    seen_foreign.add(orig)
                                    unique_foreign.append(orig)
                    if not unique_foreign:
                        print("[翻译] 热榜均为中文，跳过 AI 翻译以节省 Token")
                    else:
                        print(f"[翻译] 热榜去重并跳过中文后：仅发送 {len(unique_foreign)} 条外文标题")
                        fake_rd = {
                            "stats": [{"word": "__foreign_hot__", "titles": [{"title": t} for t in unique_foreign]}],
                            "new_titles": [],
                        }
                        translated_fake, _, _, _ = _d.translate_content(
                            report_data=fake_rd, display_regions=_r,
                            skip_rss=True, skip_standalone=True,
                        )
                        trans_map = {}
                        fake_stats = translated_fake.get("stats") or []
                        if fake_stats and len(fake_stats[0].get("titles") or []) == len(unique_foreign):
                            for orig, item in zip(unique_foreign, fake_stats[0]["titles"]):
                                new_t = item.get("title", "")
                                if new_t and new_t != orig:
                                    trans_map[orig] = new_t
                        if trans_map:
                            for grp in stats or []:
                                for entry in grp.get("titles") or []:
                                    orig = entry.get("title", "")
                                    if orig in trans_map:
                                        entry["title"] = trans_map[orig]
                            for section_key in ("stats", "new_titles"):
                                for grp in rd.get(section_key) or []:
                                    for entry in grp.get("titles") or []:
                                        orig = entry.get("title", "")
                                        if orig in trans_map:
                                            entry["title"] = trans_map[orig]
                self._postprocess_display_items(
                    stats=stats,
                    rss_items=rss_items,
                    rss_new_items=rss_new_items,
                    rd=rd,
                )
                return rd

        # 无论是否开启翻译，均挂载后处理钩子以确保 generate_html 内部 prepare_report 之后仍按时间正序排列
        if translate_report_func is None:
            def translate_report_func(rd):
                self._postprocess_display_items(
                    stats=stats,
                    rss_items=rss_items,
                    rss_new_items=rss_new_items,
                    rd=rd,
                )
                return rd

        # 2. [CUSTOM-INCREMENTAL] 正式出报前对同标签候选做 AI 语义聚类去重（置于 AI 研报之前）
        interval_active = os.environ.get("TRENDRADAR_INTERVAL_QUERY_ACTIVE") == "1"
        if not is_silent_collect:
            if interval_active and rss_new_items is not None:
                stats, rss_new_items = self._cluster_dedup_groups(
                    stats,
                    rss_new_items,
                    label="热榜+本时段新增RSS",
                    sync_target_rss=rss_items,
                )
                if rss_items:
                    new_rss_keys = {
                        (t.get("url") or t.get("title"))
                        for grp in (rss_new_items or [])
                        for t in (grp.get("titles") or [])
                    }
                    _, rss_items = self._cluster_dedup_groups(
                        None,
                        rss_items,
                        label="全天RSS回溯区",
                        skip_if_all_in_urls=new_rss_keys,
                    )
            else:
                stats, rss_items = self._cluster_dedup_groups(
                    stats, rss_items, label="热榜+RSS"
                )

        # 3. AI 分析（在翻译和语义去重之后执行，避免重复快讯干扰研报判断）
        ai_rss_input = rss_new_items if interval_active else rss_items

        ai_result = None
        ai_config = self.ctx.config.get("AI_ANALYSIS", {})
        has_ai_input = bool(
            stats
            or (ai_config.get("INCLUDE_RSS", True) and ai_rss_input)
            or (ai_config.get("INCLUDE_WEB_SEARCH", True) and search_items)
            or (ai_config.get("INCLUDE_STANDALONE", False) and standalone_data)
        )
        if ai_config.get("ENABLED", False) and has_ai_input:
            mode_strategy = self._get_mode_strategy()
            report_type = mode_strategy["report_type"]
            ai_result = self._run_ai_analysis(
                stats, ai_rss_input, mode, report_type, id_to_name,
                current_results=data_source, schedule=schedule,
                standalone_data=standalone_data,
                search_items=search_items,
            )

        # [CUSTOM-INCREMENTAL] 跨库区间模式下，同步更新 new_titles 为“区间累计+高分+去重后”的热榜新增，对齐顶部统计口径
        if interval_active and isinstance(new_titles, dict):
            name_to_id = {v: k for k, v in id_to_name.items()} if id_to_name else {}
            new_titles.clear()
            for stat in stats or []:
                for entry in stat.get("titles", []):
                    if not entry.get("is_new"):
                        continue
                    primary_src = entry.get("source_name", "").split(" · ")[0].strip()
                    src_id = name_to_id.get(primary_src, primary_src or "hotlist")
                    new_titles.setdefault(src_id, {})[entry["title"]] = {
                        "ranks": entry.get("ranks", []),
                        "url": entry.get("url", ""),
                        "mobileUrl": entry.get("mobile_url", ""),
                        "count": entry.get("count", 1),
                    }

        # 计算 RSS / 联网搜索匹配条数（供 HTML 和推送共用）
        self._rss_matched_count = sum(stat.get("count", 0) for stat in rss_items) if rss_items else 0
        self._search_matched_count = sum(stat.get("count", 0) for stat in search_items) if search_items else 0
        self._search_new_count = sum(stat.get("count", 0) for stat in search_new_items) if search_new_items else 0

        # [CUSTOM-INCREMENTAL] HTML生成（静默采集时段跳过渲染，只保留正式报告）
        html_file = None
        should_generate_html = self.ctx.config["STORAGE"]["FORMATS"]["HTML"]
        if is_silent_collect:
            should_generate_html = False
            print("[HTML] 调度器: 静默采集时段，跳过生成静态 HTML 报告")

        if should_generate_html:
            self._postprocess_display_items(
                stats=stats,
                rss_items=rss_items,
                rss_new_items=rss_new_items,
            )
            display_regions = self.ctx.config.get("DISPLAY", {}).get("REGIONS", {})
            html_standalone = standalone_data if display_regions.get("STANDALONE", False) else None
            html_ai = ai_result if display_regions.get("AI_ANALYSIS", True) else None
            html_search = search_items if display_regions.get("WEB_SEARCH", True) else None
            html_search_new = search_new_items if (display_regions.get("WEB_SEARCH", True) and display_regions.get("NEW_ITEMS", True)) else None
            # 统计主列表中实际带有 NEW 标签的条目数，使顶部「新增热点」与页面实际徽标一致
            actual_hot_new = {
                "__display__": {
                    entry["title"]: {}
                    for grp in (stats or [])
                    for entry in (grp.get("titles") or [])
                    if entry.get("is_new")
                }
            }
            actual_rss_new = [
                {
                    "word": grp.get("word", ""),
                    "titles": [t for t in (grp.get("titles") or []) if t.get("is_new")],
                }
                for grp in (rss_items or [])
            ]
            html_new_titles = actual_hot_new if actual_hot_new["__display__"] else None
            html_rss_new = [g for g in actual_rss_new if g["titles"]] or None
            html_file = self.ctx.generate_html(
                stats,
                total_titles,
                failed_ids=failed_ids,
                new_titles=html_new_titles,
                id_to_name=id_to_name,
                mode=mode,
                update_info=self.update_info if self.ctx.config["SHOW_VERSION_UPDATE"] else None,
                rss_items=rss_items,
                rss_new_items=html_rss_new,
                search_items=html_search,
                search_new_items=html_search_new,
                ai_analysis=html_ai,
                standalone_data=html_standalone,
                frequency_file=self.frequency_file,
                report_metadata={
                    "hotlist_total": total_titles,
                    "platform_total": len(self.ctx.platform_ids) if self.ctx.config["ENABLE_CRAWLER"] else 0,
                    "rss_matched_count": self._rss_matched_count,
                    "rss_total_count": self._rss_total_count,
                    "rss_source_total": self._rss_source_total,
                    "rss_source_failed": self._rss_source_failed,
                    "search_matched_count": self._search_matched_count,
                    "search_total_count": self._search_total_count,
                    "search_topic_total": self._search_topic_total,
                    "search_topic_failed": self._search_topic_failed,
                    "search_new_count": self._search_new_count,
                },
                translate_report_func=translate_report_func,
            )

        return stats, html_file, ai_result, rss_items, standalone_data, rss_new_items, search_items, search_new_items

    def _postprocess_display_items(
        self,
        stats: Optional[List[Dict]],
        rss_items: Optional[List] = None,
        rss_new_items: Optional[List] = None,
        rd: Optional[Dict] = None,
    ) -> None:
        """统一时间冒号格式、清理跨日已播报旧热榜的 NEW 标签，并按首次上榜/发布时间正序排列"""
        import re
        import sqlite3
        from datetime import datetime, timedelta

        today_str = self.ctx.format_date()  # YYYY-MM-DD
        today_dt = datetime.strptime(today_str, "%Y-%m-%d")
        today_mm_dd = today_dt.strftime("%m-%d")
        curr_year = today_dt.year

        # 1. 收集本轮候选的热榜标题与 RSS URL，仅针对候选集合向昨日库做索引精确查询
        candidate_hot_titles = set()
        for grp_list in (stats, (rd.get("stats") if rd else None), (rd.get("new_titles") if rd else None)):
            for grp in grp_list or []:
                for entry in grp.get("titles") or []:
                    t = entry.get("title")
                    if t:
                        candidate_hot_titles.add(t)

        candidate_rss_urls = set()
        for grp_list in (rss_items, rss_new_items):
            for grp in grp_list or []:
                for entry in grp.get("titles") or []:
                    u = entry.get("url")
                    if u:
                        candidate_rss_urls.add(u)

        carried_over_titles = set()
        carried_over_rss_urls = set()
        prev_dt = today_dt - timedelta(days=1)
        prev_date_str = prev_dt.strftime("%Y-%m-%d")
        prev_news_db = Path("output/news") / f"{prev_date_str}.db"
        prev_rss_db = Path("output/rss") / f"{prev_date_str}.db"

        if (candidate_hot_titles and prev_news_db.exists()) or (candidate_rss_urls and prev_rss_db.exists()):
            # 动态获取昨日末次出报截止时间（优先昨日推送记录 -> 次选游标文件 -> 兜底 20:00:00）
            last_push_hms = ""
            if prev_news_db.exists():
                try:
                    conn = sqlite3.connect(str(prev_news_db))
                    cur = conn.cursor()
                    cur.execute("SELECT MAX(executed_at) FROM schedule_records WHERE action = 'push'")
                    row = cur.fetchone()
                    if row and row[0]:
                        ts_part = str(row[0]).strip().split()[-1]
                        if len(ts_part) >= 5:
                            last_push_hms = ts_part if len(ts_part) >= 8 else f"{ts_part}:00"
                    conn.close()
                except Exception:
                    pass

            if not last_push_hms:
                try:
                    cursor_file = Path("output") / ".last_report_cursor.json"
                    if cursor_file.exists():
                        cdata = json.loads(cursor_file.read_text(encoding="utf-8"))
                        lrt = str(cdata.get("last_report_time") or "").strip()
                        if lrt.startswith(prev_date_str) and " " in lrt:
                            ts_part = lrt.split()[-1]
                            last_push_hms = ts_part if len(ts_part) >= 8 else f"{ts_part}:00"
                except Exception:
                    pass

            if not last_push_hms:
                last_push_hms = "20:00:00"

            def _is_before_cutoff(first_ct) -> bool:
                ct_str = str(first_ct or "").strip()
                ct_hms = ct_str.split()[-1].replace("-", ":") if ct_str else "00:00:00"
                if len(ct_hms) == 5:
                    ct_hms += ":00"
                return ct_hms <= last_push_hms

            # 1a. 精确批量查询昨日热榜旧闻
            if candidate_hot_titles and prev_news_db.exists():
                try:
                    conn = sqlite3.connect(str(prev_news_db))
                    cur = conn.cursor()
                    q_list = list(candidate_hot_titles)
                    for i in range(0, len(q_list), 500):
                        chunk = q_list[i : i + 500]
                        placeholders = ",".join(["?"] * len(chunk))
                        cur.execute(
                            f"SELECT title, first_crawl_time FROM news_items WHERE title IN ({placeholders})",
                            chunk,
                        )
                        for title, first_ct in cur.fetchall():
                            if title and _is_before_cutoff(first_ct):
                                carried_over_titles.add(title)
                    conn.close()
                except Exception:
                    pass

            # 1b. 精确批量查询昨日 RSS 旧闻（走 url 唯一索引）
            if candidate_rss_urls and prev_rss_db.exists():
                try:
                    conn = sqlite3.connect(str(prev_rss_db))
                    cur = conn.cursor()
                    u_list = list(candidate_rss_urls)
                    for i in range(0, len(u_list), 500):
                        chunk = u_list[i : i + 500]
                        placeholders = ",".join(["?"] * len(chunk))
                        cur.execute(
                            f"SELECT url, first_crawl_time FROM rss_items WHERE url IN ({placeholders})",
                            chunk,
                        )
                        for url, first_ct in cur.fetchall():
                            if url and _is_before_cutoff(first_ct):
                                carried_over_rss_urls.add(url)
                    conn.close()
                except Exception:
                    pass

        def _fix_time_colon(td: str) -> str:
            if not td:
                return td
            # 仅将时间部分 HH-MM 转为 HH:MM，保留日期 MM-DD 中的横杠
            td = re.sub(r"^(\d{2}-\d{2}\s+)(\d{2})-(\d{2})", r"\1\2:\3", td)
            td = re.sub(r"^(\d{2})-(\d{2})(?=$|~)", r"\1:\2", td)
            td = re.sub(r"(~\d{2}-\d{2}\s+)(\d{2})-(\d{2})$", r"\1\2:\3", td)
            td = re.sub(r"~(\d{2})-(\d{2})$", r"~\1:\2", td)
            return td

        def _hotlist_sort_key(entry: Dict):
            raw_t = str(entry.get("time_display") or entry.get("first_time") or "").strip()
            m_full = re.match(r"^(\d{2}-\d{2})\s+(\d{2})[-:](\d{2})", raw_t)
            if m_full:
                mm_dd = m_full.group(1)
                hh_mm = f"{m_full.group(2)}:{m_full.group(3)}"
            else:
                m_hm = re.match(r"^(\d{2})[-:](\d{2})", raw_t)
                mm_dd = today_mm_dd
                hh_mm = f"{m_hm.group(1)}:{m_hm.group(2)}" if m_hm else "99:99"
            yr = curr_year - 1 if (today_mm_dd.startswith("01-") and mm_dd.startswith("12-")) else curr_year
            return (f"{yr:04d}-{mm_dd} {hh_mm}", entry.get("title", ""))

        # 2. 处理热榜分组（格式修正 + 去跨日旧闻 NEW + 按最先上榜升序）
        target_groups = []
        if stats:
            target_groups.extend(stats)
        if rd:
            target_groups.extend(rd.get("stats") or [])

        for grp in target_groups:
            titles = grp.get("titles") or []
            for entry in titles:
                if "time_display" in entry:
                    entry["time_display"] = _fix_time_colon(entry["time_display"])
                if "first_time" in entry and entry["first_time"]:
                    entry["first_time"] = re.sub(
                        r"^(\d{2})-(\d{2})$", r"\1:\2", str(entry["first_time"])
                    )
                if entry.get("title") in carried_over_titles:
                    entry["is_new"] = False
            titles.sort(key=_hotlist_sort_key)

        if rd and rd.get("new_titles"):
            cleaned_new_groups = []
            for grp in rd.get("new_titles") or []:
                kept = []
                for entry in grp.get("titles") or []:
                    if "time_display" in entry:
                        entry["time_display"] = _fix_time_colon(entry["time_display"])
                    if entry.get("title") not in carried_over_titles:
                        kept.append(entry)
                if kept:
                    kept.sort(key=_hotlist_sort_key)
                    grp["titles"] = kept
                    cleaned_new_groups.append(grp)
            rd["new_titles"] = cleaned_new_groups

        # 3. RSS 按最先发布时间升序排列（深入每个标签分组内部对 titles 排序）
        def _rss_sort_key(item) -> str:
            if isinstance(item, dict):
                pub = (
                    item.get("published_at")
                    or item.get("pub_date")
                    or item.get("time_display")
                    or item.get("time")
                    or ""
                )
            else:
                pub = getattr(item, "published_at", "") or getattr(item, "pub_date", "") or ""
            pub_str = str(pub).strip().replace("T", " ")
            if not pub_str:
                return "9999-99-99 99:99:99"
            # 若仅有 MM-DD HH:MM（无年份），自动补全年份（处理跨年 12月 -> 1月）
            m_short = re.match(r"^(\d{2}-\d{2})\s+(\d{2}:\d{2}(?::\d{2})?)", pub_str)
            if m_short:
                mm_dd, hms = m_short.group(1), m_short.group(2)
                yr = curr_year - 1 if (today_mm_dd.startswith("01-") and mm_dd.startswith("12-")) else curr_year
                return f"{yr:04d}-{mm_dd} {hms}"
            return pub_str

        for group_list in (rss_items, rss_new_items):
            if not group_list:
                continue
            for grp in group_list:
                if isinstance(grp, dict) and grp.get("titles"):
                    for entry in grp["titles"]:
                        if isinstance(entry, dict) and entry.get("url") in carried_over_rss_urls:
                            entry["is_new"] = False
                    grp["titles"].sort(key=_rss_sort_key)

    def _send_dingtalk_link_notice(
        self,
        dingtalk_urls: str,
        report_type: str,
        mode: str,
        html_file_path: Optional[str],
        news_count: int,
        rss_count: int,
        search_count: int,
    ) -> bool:
        """向钉钉发送精简报告生成提醒与对应历史 HTML 报告链接"""
        import urllib.request
        import yaml

        base_url = self.ctx.config.get("REPORT_BASE_URL", "")
        if not base_url:
            try:
                raw_cfg = yaml.safe_load(Path("config/config.yaml").read_text(encoding="utf-8")) or {}
                base_url = (raw_cfg.get("notification") or {}).get("report_base_url", "")
            except Exception:
                pass
        base_url = (base_url or "http://localhost:8888").rstrip("/")
        if html_file_path:
            norm_path = html_file_path.replace("\\", "/")
            if norm_path.startswith("output/"):
                rel_path = norm_path[len("output/"):]
            else:
                rel_path = norm_path.lstrip("/")
            report_url = f"{base_url}/{rel_path}"
        else:
            report_url = f"{base_url}/html/latest/{mode}.html"

        now_str = self.ctx.get_time().strftime("%Y-%m-%d %H:%M")
        parts = []
        if news_count > 0:
            parts.append(f"热榜 {news_count} 条")
        if rss_count > 0:
            parts.append(f"RSS {rss_count} 条")
        if search_count > 0:
            parts.append(f"搜索 {search_count} 条")
        summary_str = " + ".join(parts) if parts else "已完成更新"

        title = f"TR news 热点新闻报告已生成（{report_type}）"
        md_text = (
            f"### {title}\n\n"
            f"- **生成时间**：{now_str}\n"
            f"- **本期收录**：{summary_str}\n"
            f"- **报告链接**：[点击查看完整网页报告]({report_url})\n\n"
            f"> 历史直达：`{report_url}`"
        )
        payload = json.dumps(
            {
                "msgtype": "markdown",
                "markdown": {
                    "title": title,
                    "text": md_text,
                },
            },
            ensure_ascii=False,
        ).encode("utf-8")

        urls = [u.strip() for u in dingtalk_urls.split(";") if u.strip()]
        any_ok = False
        for idx, url in enumerate(urls, 1):
            try:
                req = urllib.request.Request(
                    url,
                    data=payload,
                    headers={"Content-Type": "application/json; charset=utf-8"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=15) as resp:
                    resp_data = json.loads(resp.read().decode("utf-8"))
                    if resp_data.get("errcode") == 0:
                        print(f"[推送] 钉钉精简链接通知发送成功 (账号 {idx}): {report_url}")
                        any_ok = True
                    else:
                        print(f"[推送] 钉钉通知返回异常 (账号 {idx}): {resp_data}")
            except Exception as e:
                print(f"[推送] 钉钉精简链接通知发送失败 (账号 {idx}): {e}")
        return any_ok

    def _send_notification_if_needed(
        self,
        stats: List[Dict],
        report_type: str,
        mode: str,
        failed_ids: Optional[List] = None,
        new_titles: Optional[Dict] = None,
        id_to_name: Optional[Dict] = None,
        html_file_path: Optional[str] = None,
        rss_items: Optional[List[Dict]] = None,
        rss_new_items: Optional[List[Dict]] = None,
        search_items: Optional[List[Dict]] = None,
        search_new_items: Optional[List[Dict]] = None,
        standalone_data: Optional[Dict] = None,
        ai_result: Optional[AIAnalysisResult] = None,
        current_results: Optional[Dict] = None,
        schedule: ResolvedSchedule = None,
    ) -> bool:
        """统一的通知发送逻辑，包含所有判断条件，支持热榜+RSS+联网搜索合并推送+AI分析+独立展示区"""
        has_notification = self._has_notification_configured()
        cfg = self.ctx.config

        # 检查是否有有效内容（热榜、RSS 或联网搜索）
        has_news_content = self._has_valid_content(stats, new_titles)
        has_rss_content = bool(rss_items and len(rss_items) > 0)
        has_search_content = bool(search_items and len(search_items) > 0)
        has_any_content = has_news_content or has_rss_content or has_search_content

        # 计算各数据源匹配条数
        news_count = sum(len(stat.get("titles", [])) for stat in stats) if stats else 0
        rss_count = sum(stat.get("count", 0) for stat in rss_items) if rss_items else 0
        search_count = sum(stat.get("count", 0) for stat in search_items) if search_items else 0

        if (
            cfg["ENABLE_NOTIFICATION"]
            and has_notification
            and has_any_content
        ):
            # 输出推送内容统计
            content_parts = []
            if news_count > 0:
                content_parts.append(f"热榜 {news_count} 条")
            if rss_count > 0:
                content_parts.append(f"RSS {rss_count} 条")
            if search_count > 0:
                content_parts.append(f"联网搜索 {search_count} 条")
            total_count = news_count + rss_count + search_count
            print(f"[推送] 准备发送：{' + '.join(content_parts)}，合计 {total_count} 条")

            # 调度系统决策
            if not schedule.push:
                print("[推送] 调度器: 当前时间段不执行推送")
                return False

            if schedule.once_push and schedule.period_key:
                scheduler = self.ctx.create_scheduler()
                date_str = self.ctx.format_date()
                if scheduler.already_executed(schedule.period_key, "push", date_str):
                    print(f"[推送] 调度器: 时间段 {schedule.period_name or schedule.period_key} 今天已推送过，跳过")
                    return False
                else:
                    print(f"[推送] 调度器: 时间段 {schedule.period_name or schedule.period_key} 今天首次推送")

            # AI 分析：优先使用传入的结果，避免重复分析
            if ai_result is None:
                ai_config = cfg.get("AI_ANALYSIS", {})
                if ai_config.get("ENABLED", False):
                    ai_rss_input = (
                        rss_new_items
                        if os.environ.get("TRENDRADAR_INTERVAL_QUERY_ACTIVE") == "1"
                        else rss_items
                    )
                    ai_result = self._run_ai_analysis(
                        stats, ai_rss_input, mode, report_type, id_to_name,
                        current_results=current_results, schedule=schedule,
                        standalone_data=standalone_data,
                        search_items=search_items,
                    )

            # 准备报告数据（遵循 display.regions.new_items 开关）
            display_regions = cfg.get("DISPLAY", {}).get("REGIONS", {})
            push_new_titles = new_titles if display_regions.get("NEW_ITEMS", True) else None
            push_rss_new = rss_new_items if display_regions.get("NEW_ITEMS", True) else None
            report_data = self.ctx.prepare_report(stats, failed_ids, push_new_titles, id_to_name, mode, frequency_file=self.frequency_file)

            # 注入元数据（用于推送头部展示）
            report_data["hotlist_total"] = self._hotlist_total_count
            report_data["platform_total"] = len(self.ctx.platform_ids) if self.ctx.config["ENABLE_CRAWLER"] else 0
            report_data["rss_matched_count"] = self._rss_matched_count
            report_data["rss_total_count"] = self._rss_total_count
            report_data["rss_source_total"] = self._rss_source_total
            report_data["rss_source_failed"] = self._rss_source_failed
            report_data["search_matched_count"] = self._search_matched_count
            report_data["search_total_count"] = self._search_total_count
            report_data["search_topic_total"] = self._search_topic_total
            report_data["search_topic_failed"] = self._search_topic_failed
            report_data["search_new_count"] = self._search_new_count

            # 是否发送版本更新信息
            update_info_to_send = self.update_info if cfg["SHOW_VERSION_UPDATE"] else None

            self._postprocess_display_items(
                stats=stats,
                rss_items=rss_items,
                rss_new_items=push_rss_new,
                rd=report_data,
            )

            # [CUSTOM-INCREMENTAL] 钉钉单独发送精简报告链接通知，不走全量长文拆分推送
            orig_dingtalk_url = cfg.get("DINGTALK_WEBHOOK_URL", "")
            dingtalk_ok = False
            if orig_dingtalk_url and orig_dingtalk_url.strip():
                dingtalk_ok = self._send_dingtalk_link_notice(
                    dingtalk_urls=orig_dingtalk_url.strip(),
                    report_type=report_type,
                    mode=mode,
                    html_file_path=html_file_path,
                    news_count=news_count,
                    rss_count=rss_count,
                    search_count=search_count,
                )

            # 使用 NotificationDispatcher 发送其余渠道（如邮件完整报告）
            # RSS/独立展示区/联网搜索/热榜均已在分析流水线中完成去重翻译，推送阶段临时关闭热榜翻译避免重复调用
            dispatcher = self.ctx.create_notification_dispatcher()
            hotlist_scope = cfg.get("AI_TRANSLATION", {}).get("SCOPE", {})
            orig_hot_flag = hotlist_scope.get("HOTLIST", False)
            hotlist_scope["HOTLIST"] = False
            cfg["DINGTALK_WEBHOOK_URL"] = ""
            try:
                results = dispatcher.dispatch_all(
                    report_data=report_data,
                    report_type=report_type,
                    update_info=update_info_to_send,
                    proxy_url=self.proxy_url,
                    mode=mode,
                    html_file_path=html_file_path,
                    rss_items=rss_items,
                    rss_new_items=push_rss_new,
                    search_items=search_items,
                    search_new_items=search_new_items,
                    ai_analysis=ai_result,
                    standalone_data=standalone_data,
                    skip_translation=True,
                )
            finally:
                hotlist_scope["HOTLIST"] = orig_hot_flag
                cfg["DINGTALK_WEBHOOK_URL"] = orig_dingtalk_url

            any_pushed = bool(results and any(results.values())) or dingtalk_ok
            if not results and not dingtalk_ok:
                print("未配置任何通知渠道，跳过通知发送")
                return False

            # 记录推送成功
            if any_pushed:
                if schedule.once_push and schedule.period_key:
                    scheduler = self.ctx.create_scheduler()
                    date_str = self.ctx.format_date()
                    scheduler.record_execution(schedule.period_key, "push", date_str)

            return any_pushed

        elif cfg["ENABLE_NOTIFICATION"] and not has_notification:
            print("⚠️ 警告：通知功能已启用但未配置任何通知渠道，将跳过通知发送")
        elif not cfg["ENABLE_NOTIFICATION"]:
            print(f"跳过{report_type}通知：通知功能已禁用")
        elif (
            cfg["ENABLE_NOTIFICATION"]
            and has_notification
            and not has_any_content
        ):
            mode_strategy = self._get_mode_strategy()
            if self.report_mode == "incremental":
                if not has_rss_content and not has_search_content:
                    print("跳过通知：增量模式下未检测到匹配的新闻、RSS 或联网搜索结果")
                else:
                    print("跳过通知：增量模式下新闻未匹配到关键词")
            else:
                print(
                    f"跳过通知：{mode_strategy['mode_name']}下未检测到匹配的新闻、RSS 或联网搜索结果"
                )

        return False

    def _initialize_and_check_config(self) -> bool:
        """通用初始化和配置检查。返回 True 表示可以继续执行。"""
        now = self.ctx.get_time()
        print(f"当前北京时间: {now.strftime('%Y-%m-%d %H:%M:%S')}")

        has_any_source = (
            self.ctx.config["ENABLE_CRAWLER"]
            or self.ctx.rss_enabled
            or self.ctx.web_search_enabled
        )
        if not has_any_source:
            print("热榜、RSS 和联网搜索数据源均已禁用，程序退出")
            return False

        has_notification = self._has_notification_configured()
        if not self.ctx.config["ENABLE_NOTIFICATION"]:
            print("通知功能已禁用（ENABLE_NOTIFICATION=False），将只进行数据抓取")
        elif not has_notification:
            print("未配置任何通知渠道，将只进行数据抓取，不发送通知")
        else:
            print("通知功能已启用，将发送通知")

        mode_strategy = self._get_mode_strategy()
        print(f"报告模式: {self.report_mode}")
        print(f"运行模式: {mode_strategy['description']}")
        return True

    def _crawl_data(self) -> Tuple[Dict, Dict, List]:
        """执行数据爬取"""
        if not self.ctx.config["ENABLE_CRAWLER"]:
            print("[热榜] 热榜抓取已禁用，跳过热榜爬取")
            return {}, {}, []
        ids = []
        domain_rules = {}
        for platform in self.ctx.platforms:
            if "name" in platform:
                ids.append((platform["id"], platform["name"]))
            else:
                ids.append(platform["id"])
            expected_domain = platform.get("expected_domain", "")
            if expected_domain:
                domain_rules[platform["id"]] = expected_domain

        print(
            f"配置的监控平台: {[p.get('name', p['id']) for p in self.ctx.platforms]}"
        )
        print(f"开始爬取数据，请求间隔 {self.request_interval} 毫秒")
        Path("output").mkdir(parents=True, exist_ok=True)

        results, id_to_name, failed_ids = self.data_fetcher.crawl_websites(
            ids, self.request_interval, domain_rules=domain_rules
        )

        # 转换为 NewsData 格式并保存到存储后端
        crawl_time = self.ctx.format_time()
        crawl_date = self.ctx.format_date()
        news_data = convert_crawl_results_to_news_data(
            results, id_to_name, failed_ids, crawl_time, crawl_date
        )

        # 保存到存储后端（SQLite）
        if self.storage_manager.save_news_data(news_data):
            print(f"数据已保存到存储后端: {self.storage_manager.backend_name}")

        # 保存 TXT 快照（如果启用）
        txt_file = self.storage_manager.save_txt_snapshot(news_data)
        if txt_file:
            print(f"TXT 快照已保存: {txt_file}")

        return results, id_to_name, failed_ids

    def _crawl_rss_data(self) -> Tuple[Optional[List[Dict]], Optional[List[Dict]], Optional[List[Dict]], set]:
        """
        执行 RSS 数据抓取

        Returns:
            (rss_items, rss_new_items, raw_rss_items, rss_new_urls) 元组：
            - rss_items: 统计条目列表（按模式处理，用于统计区块）
            - rss_new_items: 新增条目列表（用于新增区块）
            - raw_rss_items: 原始 RSS 条目列表（用于独立展示区）
            - rss_new_urls: 原始新增 RSS 条目的 URL 集合（用于 AI 模式 is_new 检测）
            如果未启用或失败返回 (None, None, None, set())
        """
        if not self.ctx.rss_enabled:
            return None, None, None, set()

        rss_feeds = self.ctx.rss_feeds
        if not rss_feeds:
            print("[RSS] 未配置任何 RSS 源")
            return None, None, None, set()

        try:
            from trendradar.crawler.rss import RSSFetcher, RSSFeedConfig

            # 构建 RSS 源配置
            feeds = []
            for feed_config in rss_feeds:
                # 读取并验证单个 feed 的 max_age_days（可选）
                max_age_days_raw = feed_config.get("max_age_days")
                max_age_days = None
                if max_age_days_raw is not None:
                    try:
                        max_age_days = int(max_age_days_raw)
                        if max_age_days < 0:
                            feed_id = feed_config.get("id", "unknown")
                            print(f"[警告] RSS feed '{feed_id}' 的 max_age_days 为负数，将使用全局默认值")
                            max_age_days = None
                    except (ValueError, TypeError):
                        feed_id = feed_config.get("id", "unknown")
                        print(f"[警告] RSS feed '{feed_id}' 的 max_age_days 格式错误：{max_age_days_raw}")
                        max_age_days = None

                feed = RSSFeedConfig(
                    id=feed_config.get("id", ""),
                    name=feed_config.get("name", ""),
                    url=feed_config.get("url", ""),
                    max_items=feed_config.get("max_items", 50),
                    enabled=feed_config.get("enabled", True),
                    max_age_days=max_age_days,  # None=使用全局，0=禁用，>0=覆盖
                )
                if feed.id and feed.url and feed.enabled:
                    feeds.append(feed)

            if not feeds:
                print("[RSS] 没有启用的 RSS 源")
                return None, None, None, set()

            # 创建抓取器
            rss_config = self.ctx.rss_config
            # RSS 代理：优先使用 RSS 专属代理，否则使用爬虫默认代理
            rss_proxy_url = rss_config.get("PROXY_URL", "") or self.proxy_url or ""
            # 获取配置的时区
            timezone = self.ctx.config.get("TIMEZONE", DEFAULT_TIMEZONE)
            # 获取新鲜度过滤配置
            freshness_config = rss_config.get("FRESHNESS_FILTER", {})
            freshness_enabled = freshness_config.get("ENABLED", True)
            default_max_age_days = freshness_config.get("MAX_AGE_DAYS", 3)

            fetcher = RSSFetcher(
                feeds=feeds,
                request_interval=rss_config.get("REQUEST_INTERVAL", 2000),
                timeout=rss_config.get("TIMEOUT", 15),
                use_proxy=rss_config.get("USE_PROXY", False),
                proxy_url=rss_proxy_url,
                timezone=timezone,
                freshness_enabled=freshness_enabled,
                default_max_age_days=default_max_age_days,
            )

            # 抓取数据
            rss_data = fetcher.fetch_all()

            self._rss_source_total = len(feeds)
            self._rss_source_failed = len(rss_data.failed_ids)

            # 保存到存储后端
            if self.storage_manager.save_rss_data(rss_data):
                print(f"[RSS] 数据已保存到存储后端")

                # 处理 RSS 数据（按模式过滤）并返回用于合并推送
                return self._process_rss_data_by_mode(rss_data)
            else:
                print(f"[RSS] 数据保存失败")
                return None, None, None, set()

        except ImportError as e:
            print(f"[RSS] 缺少依赖: {e}")
            print("[RSS] 请安装 feedparser: pip install feedparser")
            return None, None, None, set()
        except Exception as e:
            print(f"[RSS] 抓取失败: {e}")
            return None, None, None, set()

    def _process_rss_data_by_mode(self, rss_data) -> Tuple[Optional[List[Dict]], Optional[List[Dict]], Optional[List[Dict]], set]:
        """
        按报告模式处理 RSS 数据，返回与热榜相同格式的统计结构

        三种模式：
        - daily: 当日汇总，统计=当天所有条目，新增=本次新增条目
        - current: 当前榜单，统计=当前榜单条目，新增=本次新增条目
        - incremental: 增量模式，统计=新增条目，新增=无

        Args:
            rss_data: 当前抓取的 RSSData 对象

        Returns:
            (rss_stats, rss_new_stats, raw_rss_items, rss_new_urls) 元组：
            - rss_stats: RSS 关键词统计列表（与热榜 stats 格式一致）
            - rss_new_stats: RSS 新增关键词统计列表（与热榜 stats 格式一致）
            - raw_rss_items: 原始 RSS 条目列表（用于独立展示区）
            - rss_new_urls: 原始新增 RSS 条目的 URL 集合（未经关键词过滤，用于 AI 模式 is_new 检测）
        """
        from trendradar.core.analyzer import count_rss_frequency

        # 从 display.regions.rss 统一控制 RSS 分析和展示
        rss_display_enabled = self.ctx.config.get("DISPLAY", {}).get("REGIONS", {}).get("RSS", True)

        # 加载关键词配置
        try:
            word_groups, filter_words, global_filters = self.ctx.load_frequency_words(self.frequency_file)
        except FileNotFoundError:
            word_groups, filter_words, global_filters = [], [], []

        timezone = self.ctx.timezone
        max_news_per_keyword = self.ctx.config.get("MAX_NEWS_PER_KEYWORD", 0)
        sort_by_position_first = self.ctx.config.get("SORT_BY_POSITION_FIRST", False)

        rss_stats = None
        rss_new_stats = None
        raw_rss_items = None  # 原始 RSS 条目列表（用于独立展示区）
        rss_new_urls = set()  # 原始新增 RSS URLs（未经关键词过滤）

        # 1. 首先获取原始条目（用于独立展示区，不受 display.regions.rss 影响）
        # 根据模式获取原始条目
        if self.report_mode == "incremental":
            new_items_dict = self.storage_manager.detect_new_rss_items(rss_data)
            if new_items_dict:
                raw_rss_items = self._convert_rss_items_to_list(new_items_dict, rss_data.id_to_name)
        elif self.report_mode == "current":
            latest_data = self.storage_manager.get_latest_rss_data(rss_data.date)
            if latest_data:
                raw_rss_items = self._convert_rss_items_to_list(latest_data.items, latest_data.id_to_name)
        else:  # daily
            all_data = self.storage_manager.get_rss_data(rss_data.date)
            if all_data:
                raw_rss_items = self._convert_rss_items_to_list(all_data.items, all_data.id_to_name)

        # 统计本模式的新鲜度过滤后条目数，不依赖展示开关或关键词匹配结果
        self._rss_total_count = len(raw_rss_items or [])

        # 如果 RSS 展示未启用，跳过关键词分析，只返回原始条目用于独立展示区
        if not rss_display_enabled:
            return None, None, raw_rss_items, rss_new_urls

        # 2. 获取新增条目（用于统计）
        new_items_dict = self.storage_manager.detect_new_rss_items(rss_data)
        new_items_list = None
        if new_items_dict:
            new_items_list = self._convert_rss_items_to_list(new_items_dict, rss_data.id_to_name)
            if new_items_list:
                print(f"[RSS] 检测到 {len(new_items_list)} 条新增")
                # 收集原始新增 URLs（未经关键词过滤，用于 AI 模式 is_new 检测）
                rss_new_urls = {item["url"] for item in new_items_list if item.get("url")}

        # 3. 根据模式获取统计条目
        if self.report_mode == "incremental":
            # 增量模式：统计条目就是新增条目
            if not new_items_list:
                print("[RSS] 增量模式：没有新增 RSS 条目")
                return None, None, raw_rss_items, rss_new_urls

            rss_stats, _ = count_rss_frequency(
                rss_items=new_items_list,
                word_groups=word_groups,
                filter_words=filter_words,
                global_filters=global_filters,
                new_items=new_items_list,  # 增量模式所有都是新增
                max_news_per_keyword=max_news_per_keyword,
                sort_by_position_first=sort_by_position_first,
                timezone=timezone,
                rank_threshold=self.rank_threshold,
                quiet=False,
            )
            if not rss_stats:
                print("[RSS] 增量模式：关键词匹配后没有内容")
                # 即使关键词匹配为空，也返回原始条目用于独立展示区
                return None, None, raw_rss_items, rss_new_urls

        elif self.report_mode == "current":
            # 当前榜单模式：统计=当前榜单所有条目
            # raw_rss_items 已在前面获取
            if not raw_rss_items:
                print("[RSS] 当前榜单模式：没有 RSS 数据")
                return None, None, None, rss_new_urls

            rss_stats, _ = count_rss_frequency(
                rss_items=raw_rss_items,
                word_groups=word_groups,
                filter_words=filter_words,
                global_filters=global_filters,
                new_items=new_items_list,  # 标记新增
                max_news_per_keyword=max_news_per_keyword,
                sort_by_position_first=sort_by_position_first,
                timezone=timezone,
                rank_threshold=self.rank_threshold,
                quiet=False,
            )
            if not rss_stats:
                print("[RSS] 当前榜单模式：关键词匹配后没有内容")
                # 即使关键词匹配为空，也返回原始条目用于独立展示区
                return None, None, raw_rss_items, rss_new_urls

            # 生成新增统计
            if new_items_list:
                rss_new_stats, _ = count_rss_frequency(
                    rss_items=new_items_list,
                    word_groups=word_groups,
                    filter_words=filter_words,
                    global_filters=global_filters,
                    new_items=new_items_list,
                    max_news_per_keyword=max_news_per_keyword,
                    sort_by_position_first=sort_by_position_first,
                    timezone=timezone,
                    rank_threshold=self.rank_threshold,
                    quiet=True,
                )

        else:
            # daily 模式：统计=当天所有条目
            # raw_rss_items 已在前面获取
            if not raw_rss_items:
                print("[RSS] 当日汇总模式：没有 RSS 数据")
                return None, None, None, rss_new_urls

            rss_stats, _ = count_rss_frequency(
                rss_items=raw_rss_items,
                word_groups=word_groups,
                filter_words=filter_words,
                global_filters=global_filters,
                new_items=new_items_list,  # 标记新增
                max_news_per_keyword=max_news_per_keyword,
                sort_by_position_first=sort_by_position_first,
                timezone=timezone,
                rank_threshold=self.rank_threshold,
                quiet=False,
            )
            if not rss_stats:
                print("[RSS] 当日汇总模式：关键词匹配后没有内容")
                # 即使关键词匹配为空，也返回原始条目用于独立展示区
                return None, None, raw_rss_items, rss_new_urls

            # 生成新增统计
            if new_items_list:
                rss_new_stats, _ = count_rss_frequency(
                    rss_items=new_items_list,
                    word_groups=word_groups,
                    filter_words=filter_words,
                    global_filters=global_filters,
                    new_items=new_items_list,
                    max_news_per_keyword=max_news_per_keyword,
                    sort_by_position_first=sort_by_position_first,
                    timezone=timezone,
                    rank_threshold=self.rank_threshold,
                    quiet=True,
                )

        return rss_stats, rss_new_stats, raw_rss_items, rss_new_urls

    def _convert_rss_items_to_list(self, items_dict: Dict, id_to_name: Dict) -> List[Dict]:
        """将 RSS 条目字典转换为列表格式，并应用新鲜度过滤（用于推送）"""
        rss_items = []
        filtered_count = 0
        filtered_details = []  # 用于 DEBUG 模式下的详细日志

        # 获取新鲜度过滤配置
        rss_config = self.ctx.rss_config
        freshness_config = rss_config.get("FRESHNESS_FILTER", {})
        freshness_enabled = freshness_config.get("ENABLED", True)
        default_max_age_days = freshness_config.get("MAX_AGE_DAYS", 3)
        timezone = self.ctx.config.get("TIMEZONE", DEFAULT_TIMEZONE)
        debug_mode = self.ctx.config.get("DEBUG", False)

        # 构建 feed_id -> max_age_days 的映射
        feed_max_age_map = {}
        for feed_cfg in self.ctx.rss_feeds:
            feed_id = feed_cfg.get("id", "")
            max_age = feed_cfg.get("max_age_days")
            if max_age is not None:
                try:
                    feed_max_age_map[feed_id] = int(max_age)
                except (ValueError, TypeError):
                    pass

        for feed_id, items in items_dict.items():
            # 确定此 feed 的 max_age_days
            max_days = feed_max_age_map.get(feed_id)
            if max_days is None:
                max_days = default_max_age_days

            for item in items:
                # 应用新鲜度过滤（仅在启用时）
                if freshness_enabled and max_days > 0:
                    if item.published_at and not is_within_days(item.published_at, max_days, timezone):
                        filtered_count += 1
                        # 记录详细信息用于 DEBUG 模式
                        if debug_mode:
                            days_old = calculate_days_old(item.published_at, timezone)
                            feed_name = id_to_name.get(feed_id, feed_id)
                            filtered_details.append({
                                "title": item.title[:50] + "..." if len(item.title) > 50 else item.title,
                                "feed": feed_name,
                                "days_old": days_old,
                                "max_days": max_days,
                            })
                        continue  # 跳过超过指定天数的文章

                rss_items.append({
                    "title": item.title,
                    "feed_id": feed_id,
                    "feed_name": id_to_name.get(feed_id, feed_id),
                    "url": item.url,
                    "published_at": item.published_at,
                    "summary": item.summary,
                    "author": item.author,
                })

        # 输出过滤统计
        if filtered_count > 0:
            print(f"[RSS] 新鲜度过滤：跳过 {filtered_count} 篇超过指定天数的旧文章（仍保留在数据库中）")
            # DEBUG 模式下显示详细信息
            if debug_mode and filtered_details:
                print(f"[RSS] 被过滤的文章详情（共 {len(filtered_details)} 篇）：")
                for detail in filtered_details[:10]:  # 最多显示 10 条
                    days_str = f"{detail['days_old']:.1f}" if detail['days_old'] else "未知"
                    print(f"  - [{days_str}天前] [{detail['feed']}] {detail['title']} (限制: {detail['max_days']}天)")
                if len(filtered_details) > 10:
                    print(f"  ... 还有 {len(filtered_details) - 10} 篇被过滤")

        return rss_items

    def _filter_rss_by_keywords(self, rss_items: List[Dict]) -> List[Dict]:
        """使用关键词文件过滤 RSS 条目"""
        try:
            word_groups, filter_words, global_filters = self.ctx.load_frequency_words(self.frequency_file)
            if word_groups or filter_words or global_filters:
                from trendradar.core.frequency import matches_word_groups
                filtered_items = []
                for item in rss_items:
                    title = item.get("title", "")
                    if matches_word_groups(title, word_groups, filter_words, global_filters):
                        filtered_items.append(item)

                original_count = len(rss_items)
                rss_items = filtered_items
                print(f"[RSS] 关键词过滤后剩余 {len(rss_items)}/{original_count} 条")

                if not rss_items:
                    print("[RSS] 关键词过滤后没有匹配内容")
                    return []
        except FileNotFoundError:
            # 关键词文件不存在时跳过过滤
            pass
        return rss_items

    def _generate_rss_html_report(self, rss_items: list, feeds_info: dict) -> str:
        """生成 RSS HTML 报告"""
        try:
            from trendradar.report.rss_html import render_rss_html_content
            from pathlib import Path

            html_content = render_rss_html_content(
                rss_items=rss_items,
                total_count=len(rss_items),
                feeds_info=feeds_info,
                get_time_func=self.ctx.get_time,
            )

            # 保存 HTML 文件（扁平化结构：output/html/日期/）
            date_folder = self.ctx.format_date()
            time_filename = self.ctx.format_time()
            output_dir = Path("output") / "html" / date_folder
            output_dir.mkdir(parents=True, exist_ok=True)

            file_path = output_dir / f"rss_{time_filename}.html"
            with open(file_path, "w", encoding="utf-8") as f:
                f.write(html_content)

            print(f"[RSS] HTML 报告已生成: {file_path}")
            return str(file_path)

        except Exception as e:
            print(f"[RSS] 生成 HTML 报告失败: {e}")
            return None

    def _crawl_web_search_data(
        self, schedule: Optional[ResolvedSchedule] = None
    ) -> Tuple[Optional[List[Dict]], Optional[List[Dict]]]:
        """
        执行联网搜索数据采集与按模式整理

        Returns:
            (search_items, search_new_items) 元组，格式为按搜索主题分组的统计列表；
            如果未启用或无结果返回 (None, None)
        """
        if not self.ctx.web_search_enabled:
            return None, None

        ws_config = self.ctx.web_search_config
        dedup_days = ws_config.get("DEDUP_DAYS", 7)
        today_str = self.ctx.format_date()

        # 调度系统判断：决定本次是否发起新的联网搜索请求
        should_fetch_now = True
        if schedule is not None:
            effective_search = schedule.search if schedule.search is not None else schedule.collect
            if not effective_search:
                print("[联网搜索] 调度器: 当前时间段不发起新的联网搜索，将读取当天已有记录")
                should_fetch_now = False
            elif schedule.once_search and schedule.period_key:
                scheduler = self.ctx.create_scheduler()
                if scheduler.already_executed(schedule.period_key, "search", today_str):
                    print(
                        f"[联网搜索] 调度器: 时间段 {schedule.period_name or schedule.period_key} "
                        "今天已搜索过，跳过重复请求"
                    )
                    should_fetch_now = False
                else:
                    print(
                        f"[联网搜索] 调度器: 时间段 {schedule.period_name or schedule.period_key} "
                        "今天首次执行联网搜索"
                    )

        if not should_fetch_now:
            # 不发起新请求时，在 daily/current 模式下尝试读取当天已存结果用于汇总报告
            if self.report_mode == "incremental":
                return None, None
            cached_data = (
                self.storage_manager.get_latest_search_data(today_str)
                if self.report_mode == "current"
                else self.storage_manager.get_search_data(today_str)
            )
            if not cached_data:
                return None, None
            self._search_topic_total = len(cached_data.items)
            self._search_topic_failed = len(cached_data.failed_ids)
            return self._process_web_search_data_by_mode(cached_data, new_items_dict=None)

        try:
            from trendradar.crawler.search import load_search_queries, WebSearchFetcher

            queries_file = (
                (schedule.search_file if schedule and schedule.search_file else None)
                or self.search_file
                or ws_config.get("QUERIES_FILE")
                or None
            )
            topics, global_exclude_words, global_exclude_sites = load_search_queries(queries_file)
            if not topics:
                print("[联网搜索] 未在搜索任务文件中找到有效搜索主题")
                return None, None

            # 合并代理配置
            fetcher_ws_config = dict(ws_config)
            if not fetcher_ws_config.get("PROXY_URL") and self.proxy_url:
                fetcher_ws_config["PROXY_URL"] = self.proxy_url

            fetcher = WebSearchFetcher(
                web_search_config=fetcher_ws_config,
                topics=topics,
                global_exclude_words=global_exclude_words,
                global_exclude_sites=global_exclude_sites,
                ai_config=self.ctx.config.get("AI", {}),
                storage_manager=self.storage_manager,
                timezone=self.ctx.timezone,
            )

            search_data = fetcher.fetch_all()
            self._search_topic_total = len(topics)
            self._search_topic_failed = len(search_data.failed_ids)

            # 在保存前先基于历史库检测新增（支持跨天去重）
            new_items_dict = self.storage_manager.detect_new_search_items(
                search_data, dedup_days=dedup_days
            )

            if self.storage_manager.save_search_data(search_data):
                print("[联网搜索] 数据已保存到存储后端")

                # 记录时间段内已完成一次联网搜索
                if (
                    schedule
                    and schedule.once_search
                    and schedule.period_key
                    and len(search_data.failed_ids) < len(topics)
                ):
                    scheduler = self.ctx.create_scheduler()
                    scheduler.record_execution(schedule.period_key, "search", today_str)

                return self._process_web_search_data_by_mode(
                    search_data, new_items_dict=new_items_dict, topics_order=[t.id for t in topics]
                )
            else:
                print("[联网搜索] 数据保存失败")
                return None, None

        except FileNotFoundError as e:
            print(f"[联网搜索] 搜索任务文件不存在: {e}")
            return None, None
        except Exception as e:
            print(f"[联网搜索] 抓取失败: {e}")
            if self.ctx.config.get("DEBUG", False):
                import traceback
                traceback.print_exc()
            return None, None

    def _process_web_search_data_by_mode(
        self,
        search_data,
        new_items_dict: Optional[Dict] = None,
        topics_order: Optional[List[str]] = None,
    ) -> Tuple[Optional[List[Dict]], Optional[List[Dict]]]:
        """按当前报告模式整理联网搜索结果为统一展示结构"""
        search_display_enabled = (
            self.ctx.config.get("DISPLAY", {}).get("REGIONS", {}).get("WEB_SEARCH", True)
        )
        ws_config = self.ctx.web_search_config
        global_max = ws_config.get("MAX_ITEMS_PER_TOPIC", 8)

        # 构建新增 URL 集合（按 topic_id）
        new_url_map: Dict[str, set] = {}
        if new_items_dict:
            for tid, items in new_items_dict.items():
                new_url_map[tid] = {it.url for it in items if it.url}

        # 根据报告模式确定主数据集合
        if self.report_mode == "incremental":
            if not new_items_dict:
                print("[联网搜索] 增量模式：本次没有新的搜索结果")
                self._search_total_count = 0
                return None, None
            base_items_dict = new_items_dict
            id_to_name = search_data.id_to_name
            id_to_query = search_data.id_to_query
            id_to_provider = search_data.id_to_provider
        elif self.report_mode == "current":
            latest_data = self.storage_manager.get_latest_search_data(search_data.date) or search_data
            base_items_dict = latest_data.items
            id_to_name = {**latest_data.id_to_name, **search_data.id_to_name}
            id_to_query = {**latest_data.id_to_query, **search_data.id_to_query}
            id_to_provider = {**latest_data.id_to_provider, **search_data.id_to_provider}
        else:  # daily
            all_data = self.storage_manager.get_search_data(search_data.date) or search_data
            base_items_dict = all_data.items
            id_to_name = {**all_data.id_to_name, **search_data.id_to_name}
            id_to_query = {**all_data.id_to_query, **search_data.id_to_query}
            id_to_provider = {**all_data.id_to_provider, **search_data.id_to_provider}

        self._search_total_count = sum(len(v) for v in base_items_dict.values())

        if not search_display_enabled:
            return None, None

        def _format_groups(items_map: Dict, mark_all_new: bool = False) -> List[Dict]:
            ordered_ids = []
            if topics_order:
                for tid in topics_order:
                    if tid in items_map:
                        ordered_ids.append(tid)
            for tid in items_map.keys():
                if tid not in ordered_ids:
                    ordered_ids.append(tid)

            groups: List[Dict] = []
            for tid in ordered_ids:
                raw_list = items_map.get(tid, [])
                if not raw_list:
                    continue
                # 按质量分和发布时间排序
                sorted_list = sorted(
                    raw_list,
                    key=lambda x: (x.score, x.published_at or ""),
                    reverse=True,
                )
                if global_max > 0 and self.report_mode == "daily":
                    # daily 模式合并全天多批结果时，也避免单个主题无限膨胀
                    sorted_list = sorted_list[:max(global_max, len(search_data.items.get(tid, [])))]

                titles = []
                topic_new_urls = new_url_map.get(tid, set())
                for it in sorted_list:
                    time_display = ""
                    if it.published_at:
                        time_display = format_iso_time_friendly(
                            it.published_at, self.ctx.timezone, include_date=True
                        )
                    titles.append({
                        "title": it.title,
                        "url": it.url,
                        "source_name": it.site_name or it.provider,
                        "site_icon": it.site_icon,
                        "time_display": time_display,
                        "published_at": it.published_at,
                        "snippet": it.snippet,
                        "summary": it.summary,
                        "content": it.content,
                        "score": it.score,
                        "raw_score": it.raw_score,
                        "authority": it.authority,
                        "provider": it.provider,
                        "is_new": True if mark_all_new else (it.url in topic_new_urls),
                    })

                if titles:
                    groups.append({
                        "topic_id": tid,
                        "word": id_to_name.get(tid, tid),
                        "query": id_to_query.get(tid, ""),
                        "provider": id_to_provider.get(tid, ws_config.get("PROVIDER", "deepseek")),
                        "count": len(titles),
                        "titles": titles,
                    })
            return groups

        search_stats = _format_groups(
            base_items_dict, mark_all_new=(self.report_mode == "incremental")
        )
        search_new_stats = None
        if self.report_mode != "incremental" and new_items_dict:
            search_new_stats = _format_groups(new_items_dict, mark_all_new=True) or None

        return (search_stats or None), search_new_stats

    def _execute_mode_strategy(
        self, mode_strategy: Dict, results: Dict, id_to_name: Dict, failed_ids: List,
        rss_items: Optional[List[Dict]] = None,
        rss_new_items: Optional[List[Dict]] = None,
        raw_rss_items: Optional[List[Dict]] = None,
        rss_new_urls: Optional[set] = None,
        search_items: Optional[List[Dict]] = None,
        search_new_items: Optional[List[Dict]] = None,
        schedule: Optional[ResolvedSchedule] = None,
    ) -> Optional[str]:
        """执行模式特定逻辑，支持热榜+RSS+联网搜索合并推送

        简化后的逻辑：
        - 每次运行都生成 HTML 报告（时间戳快照 + latest/{mode}.html + index.html）
        - 根据模式发送通知
        """
        # 调度系统（如外部已解析则复用，避免重复打印调度日志）
        if schedule is None:
            scheduler = self.ctx.create_scheduler()
            schedule = scheduler.resolve()

        # 使用 schedule 决定的 report_mode 覆盖全局配置
        effective_mode = schedule.report_mode
        if effective_mode != self.report_mode:
            print(f"[调度] 报告模式覆盖: {self.report_mode} -> {effective_mode}")
        self.report_mode = effective_mode

        # 重新获取 mode_strategy，确保 report_type 与覆盖后的 report_mode 一致
        mode_strategy = self._get_mode_strategy()

        # 使用 schedule 决定的 frequency_file 覆盖默认值
        self.frequency_file = schedule.frequency_file

        # 使用 schedule 决定的筛选策略覆盖默认值
        self.filter_method = schedule.filter_method or self.ctx.filter_method

        # 使用 schedule 决定的 AI 筛选兴趣文件覆盖默认值
        self.interests_file = schedule.interests_file

        # 使用 schedule 决定的联网搜索任务文件覆盖默认值
        self.search_file = schedule.search_file

        # 如果调度器说既不采集也不搜索，则直接跳过
        if not schedule.collect and schedule.search is not True:
            print("[调度] 当前时间段不执行数据采集，跳过分析流水线")
            return None
        # 获取当前监控平台ID列表
        current_platform_ids = self.ctx.platform_ids if self.ctx.config["ENABLE_CRAWLER"] else []

        new_titles = self.ctx.detect_new_titles(current_platform_ids) if current_platform_ids else {}
        time_info = self.ctx.format_time()
        try:
            word_groups, filter_words, global_filters = self.ctx.load_frequency_words(self.frequency_file)
        except FileNotFoundError:
            if current_platform_ids:
                raise
            word_groups, filter_words, global_filters = [], [], []

        html_file = None
        stats = []
        ai_result = None
        title_info = None
        standalone_data = None

        # current 模式需要使用完整的历史数据
        if self.report_mode == "current":
            analysis_data = self._load_analysis_data() if current_platform_ids else None
            if analysis_data:
                (
                    all_results,
                    historical_id_to_name,
                    historical_title_info,
                    historical_new_titles,
                    _,
                    _,
                    _,
                ) = analysis_data

                print(
                    f"current模式：使用过滤后的历史数据，包含平台：{list(all_results.keys())}"
                )

                # 使用历史数据准备独立展示区数据（包含完整的 title_info）
                standalone_data = self._prepare_standalone_data(
                    all_results, historical_id_to_name, historical_title_info, raw_rss_items
                )

                stats, html_file, ai_result, rss_items, standalone_data, rss_new_items, search_items, search_new_items = self._run_analysis_pipeline(
                    all_results,
                    self.report_mode,
                    historical_title_info,
                    historical_new_titles,
                    word_groups,
                    filter_words,
                    historical_id_to_name,
                    failed_ids=failed_ids,
                    global_filters=global_filters,
                    rss_items=rss_items,
                    rss_new_items=rss_new_items,
                    search_items=search_items,
                    search_new_items=search_new_items,
                    standalone_data=standalone_data,
                    schedule=schedule,
                    rss_new_urls=rss_new_urls,
                )

                combined_id_to_name = {**historical_id_to_name, **id_to_name}
                new_titles = historical_new_titles
                id_to_name = combined_id_to_name
                title_info = historical_title_info
                results = all_results
            elif current_platform_ids and results:
                print("❌ 严重错误：无法读取刚保存的数据文件")
                raise RuntimeError("数据一致性检查失败：保存后立即读取失败")
            else:
                # 仅启用了 RSS / 联网搜索，无热榜数据
                title_info = {}
                standalone_data = self._prepare_standalone_data({}, {}, {}, raw_rss_items)
                stats, html_file, ai_result, rss_items, standalone_data, rss_new_items, search_items, search_new_items = self._run_analysis_pipeline(
                    {},
                    self.report_mode,
                    title_info,
                    {},
                    word_groups,
                    filter_words,
                    {},
                    failed_ids=failed_ids,
                    global_filters=global_filters,
                    rss_items=rss_items,
                    rss_new_items=rss_new_items,
                    search_items=search_items,
                    search_new_items=search_new_items,
                    standalone_data=standalone_data,
                    schedule=schedule,
                    rss_new_urls=rss_new_urls,
                )
        elif self.report_mode == "daily":
            # daily 模式：使用全天累计数据
            analysis_data = self._load_analysis_data() if current_platform_ids else None
            if analysis_data:
                (
                    all_results,
                    historical_id_to_name,
                    historical_title_info,
                    historical_new_titles,
                    _,
                    _,
                    _,
                ) = analysis_data

                # 使用历史数据准备独立展示区数据（包含完整的 title_info）
                standalone_data = self._prepare_standalone_data(
                    all_results, historical_id_to_name, historical_title_info, raw_rss_items
                )

                stats, html_file, ai_result, rss_items, standalone_data, rss_new_items, search_items, search_new_items = self._run_analysis_pipeline(
                    all_results,
                    self.report_mode,
                    historical_title_info,
                    historical_new_titles,
                    word_groups,
                    filter_words,
                    historical_id_to_name,
                    failed_ids=failed_ids,
                    global_filters=global_filters,
                    rss_items=rss_items,
                    rss_new_items=rss_new_items,
                    search_items=search_items,
                    search_new_items=search_new_items,
                    standalone_data=standalone_data,
                    schedule=schedule,
                    rss_new_urls=rss_new_urls,
                )

                combined_id_to_name = {**historical_id_to_name, **id_to_name}
                new_titles = historical_new_titles
                id_to_name = combined_id_to_name
                title_info = historical_title_info
                results = all_results
            else:
                # 没有历史数据时使用当前数据
                title_info = self._prepare_current_title_info(results, time_info)
                standalone_data = self._prepare_standalone_data(
                    results, id_to_name, title_info, raw_rss_items
                )
                stats, html_file, ai_result, rss_items, standalone_data, rss_new_items, search_items, search_new_items = self._run_analysis_pipeline(
                    results,
                    self.report_mode,
                    title_info,
                    new_titles,
                    word_groups,
                    filter_words,
                    id_to_name,
                    failed_ids=failed_ids,
                    global_filters=global_filters,
                    rss_items=rss_items,
                    rss_new_items=rss_new_items,
                    search_items=search_items,
                    search_new_items=search_new_items,
                    standalone_data=standalone_data,
                    schedule=schedule,
                    rss_new_urls=rss_new_urls,
                )
        else:
            # incremental 模式：只使用当前抓取的数据
            title_info = self._prepare_current_title_info(results, time_info)
            standalone_data = self._prepare_standalone_data(
                results, id_to_name, title_info, raw_rss_items
            )
            stats, html_file, ai_result, rss_items, standalone_data, rss_new_items, search_items, search_new_items = self._run_analysis_pipeline(
                results,
                self.report_mode,
                title_info,
                new_titles,
                word_groups,
                filter_words,
                id_to_name,
                failed_ids=failed_ids,
                global_filters=global_filters,
                rss_items=rss_items,
                rss_new_items=rss_new_items,
                search_items=search_items,
                search_new_items=search_new_items,
                standalone_data=standalone_data,
                schedule=schedule,
                rss_new_urls=rss_new_urls,
            )

        if html_file:
            print(f"HTML报告已生成: {html_file}")
            print(f"最新报告已更新: output/html/latest/{self.report_mode}.html")

        # 发送通知
        pushed_ok = False
        if mode_strategy["should_send_notification"]:
            # standalone_data/rss/search 已在分析流水线中翻译过，直接复用
            pushed_ok = self._send_notification_if_needed(
                stats,
                mode_strategy["report_type"],
                self.report_mode,
                failed_ids=failed_ids,
                new_titles=new_titles,
                id_to_name=id_to_name,
                html_file_path=html_file,
                rss_items=rss_items,
                rss_new_items=rss_new_items,
                search_items=search_items,
                search_new_items=search_new_items,
                standalone_data=standalone_data,
                ai_result=ai_result,
                current_results=results,
                schedule=schedule,
            )

        # =====================================================================
        # [CUSTOM-INCREMENTAL] 正式报告时段完成后推进增量游标（静默期绝不更新游标）
        # =====================================================================
        if schedule is not None and (pushed_ok or (schedule.analyze and ai_result and ai_result.success)):
            try:
                cursor_path = Path("output") / ".last_report_cursor.json"
                cursor_path.parent.mkdir(parents=True, exist_ok=True)
                now_cursor = self.ctx.get_time().strftime("%Y-%m-%d %H:%M")
                cursor_path.write_text(
                    json.dumps(
                        {
                            "last_report_time": now_cursor,
                            "period_key": schedule.period_key or "",
                            "report_mode": self.report_mode,
                        },
                        ensure_ascii=False,
                        indent=2,
                    ),
                    encoding="utf-8",
                )
                print(f"[游标] 已更新下次增量查询起点: {now_cursor}")
            except Exception as e:
                print(f"[游标] 更新区间游标失败: {e}")

        # 打开浏览器（仅在非容器环境）
        if self._should_open_browser() and html_file:
            file_url = "file://" + str(Path(html_file).resolve())
            print(f"正在打开HTML报告: {file_url}")
            webbrowser.open(file_url)
        elif self.is_docker_container and html_file:
            print(f"HTML报告已生成（Docker环境）: {html_file}")

        return html_file

    def run(self) -> None:
        """执行分析流程"""
        try:
            if not self._initialize_and_check_config():
                return

            # 提前解析调度状态，使报告模式和搜索调度开关在采集阶段即可生效
            scheduler = self.ctx.create_scheduler()
            schedule = scheduler.resolve()
            if schedule.report_mode != self.report_mode:
                print(f"[调度] 报告模式覆盖: {self.report_mode} -> {schedule.report_mode}")
                self.report_mode = schedule.report_mode
            self.frequency_file = schedule.frequency_file
            self.search_file = schedule.search_file

            mode_strategy = self._get_mode_strategy()

            # 如果调度器规定既不采集也不搜索，直接退出
            if not schedule.collect and schedule.search is not True:
                print("[调度] 当前时间段不执行数据采集与联网搜索，跳过本轮运行")
                return

            # 1. 抓取热榜数据（如启用且调度允许采集）
            if schedule.collect:
                results, id_to_name, failed_ids = self._crawl_data()
            else:
                results, id_to_name, failed_ids = {}, {}, []

            # 2. 抓取 RSS 数据（如启用且调度允许采集）
            if schedule.collect:
                rss_items, rss_new_items, raw_rss_items, rss_new_urls = self._crawl_rss_data()
            else:
                rss_items, rss_new_items, raw_rss_items, rss_new_urls = None, None, None, set()

            # 3. 抓取联网搜索数据（如启用，支持独立于热榜/RSS 的调度控制）
            search_items, search_new_items = self._crawl_web_search_data(schedule=schedule)

            # 4. 执行模式策略，传递三大数据源进行统一分析、报告生成与合并推送
            self._execute_mode_strategy(
                mode_strategy, results, id_to_name, failed_ids,
                rss_items=rss_items, rss_new_items=rss_new_items,
                raw_rss_items=raw_rss_items, rss_new_urls=rss_new_urls,
                search_items=search_items, search_new_items=search_new_items,
                schedule=schedule,
            )

        except Exception as e:
            print(f"分析流程执行出错: {e}")
            if self.ctx.config.get("DEBUG", False):
                raise
        finally:
            # 清理资源（包括过期数据清理和数据库连接关闭）
            self.ctx.cleanup()


def main():
    """主程序入口"""
    parser = argparse.ArgumentParser(
        description="TrendRadar - 热点新闻聚合与分析工具",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
调度状态命令:
  --show-schedule        显示当前调度状态（时间段、行为开关）
诊断命令:
  --doctor               运行环境与配置体检
  --test-notification    发送测试通知到已配置渠道

示例:
  python -m trendradar                    # 正常运行
  python -m trendradar --show-schedule    # 查看当前调度状态
  python -m trendradar --doctor           # 运行一键体检
  python -m trendradar --test-notification # 测试通知渠道连通性
"""
    )
    parser.add_argument("--show-schedule", action="store_true", help="显示当前调度状态")
    parser.add_argument("--doctor", action="store_true", help="运行环境与配置体检")
    parser.add_argument("--test-notification", action="store_true", help="发送测试通知到已配置渠道")

    args = parser.parse_args()

    debug_mode = False
    try:
        if args.doctor:
            ok = run_doctor()
            if not ok:
                raise SystemExit(1)
            return

        config = load_config()

        if args.show_schedule:
            handle_status_commands(config)
            return

        if args.test_notification:
            ok = run_test_notification(config)
            if not ok:
                raise SystemExit(1)
            return

        version_url = config.get("VERSION_CHECK_URL", "")
        configs_version_url = config.get("CONFIGS_VERSION_CHECK_URL", "")

        need_update = False
        remote_version = None
        if version_url:
            need_update, remote_version = check_all_versions(version_url, configs_version_url)

        analyzer = NewsAnalyzer(config=config)

        if analyzer.is_github_actions and need_update and remote_version:
            analyzer.update_info = {
                "current_version": __version__,
                "remote_version": remote_version,
            }

        debug_mode = analyzer.ctx.config.get("DEBUG", False)
        analyzer.run()
    except FileNotFoundError as e:
        print(f"❌ 配置文件错误: {e}")
        print("\n请确保以下文件存在:")
        print("  • config/config.yaml")
        print("  • config/frequency_words.txt")
        print("\n参考项目文档进行正确配置")
    except Exception as e:
        print(f"❌ 程序运行错误: {e}")
        if debug_mode:
            raise


if __name__ == "__main__":
    main()
