"""
Scrapy 爬虫监控扩展

功能：
1. 监听爬虫运行信号，实时采集统计数据
2. 爬虫关闭时将历史数据存入 JSON 文件
3. 在独立线程中启动 Web 服务

使用方式：
在 settings.py 中添加：
    EXTENSIONS = {
        'scrapy.extensions.monitor.MonitorExtension': 500,
    }
    MONITOR_PORT = 9999  # 可选，默认 9999
"""

import json
import logging
import os
import threading
from datetime import datetime
from pathlib import Path

from scrapy import signals
from scrapy.exceptions import NotConfigured

logger = logging.getLogger(__name__)


class MonitorExtension:
    """
    监控扩展，负责采集爬虫运行数据并提供 Web 查询接口。
    """

    _stats = {}
    _lock = threading.Lock()
    _instance = None

    def __init__(self, settings):
        self.web_port = settings.getint('MONITOR_PORT', 9999)
        self.history_file = settings.get(
            'MONITOR_HISTORY_FILE',
            os.path.join(os.getcwd(), 'stats_history.json')
        )
        self.crawler = None
        self.spider = None          # 保存当前 spider 引用
        self._polling_task = None
        self._start_web_server()

    @classmethod
    def from_crawler(cls, crawler):
        if not crawler.settings.getbool('MONITOR_ENABLED', True):
            raise NotConfigured('MonitorExtension is disabled')

        ext = cls(crawler.settings)
        ext.crawler = crawler

        crawler.signals.connect(ext.spider_opened, signal=signals.spider_opened)
        crawler.signals.connect(ext.spider_closed, signal=signals.spider_closed)
        crawler.signals.connect(ext._start_polling, signal=signals.spider_opened)

        return ext

    # ==================== 信号处理 ====================

    def spider_opened(self, spider):
        """爬虫启动时初始化统计记录。"""
        self.spider = spider
        with self._lock:
            self._stats[spider.name] = {
                'status': 'running',
                'item_scraped_count': 0,
                'request_count': 0,
                'response_count': 0,
                'error_count': 0,
                'start_time': datetime.now().isoformat(),
                'end_time': None,
            }
        logger.info(f"Monitor: spider '{spider.name}' started")

    def spider_closed(self, spider, reason):
        """爬虫关闭时停止定时器、标记状态并保存历史。"""
        if self._polling_task and self._polling_task.running:
            self._polling_task.stop()

        with self._lock:
            if spider.name in self._stats:
                self._stats[spider.name]['status'] = 'finished'
                self._stats[spider.name]['end_time'] = datetime.now().isoformat()
                self._stats[spider.name]['close_reason'] = reason

        self._save_history(spider.name)
        self.spider = None
        logger.info(f"Monitor: spider '{spider.name}' closed, reason: {reason}")

    # ==================== 轮询更新统计 ====================

    def _start_polling(self, spider):
        """启动定时器，每 2 秒刷新统计数据。"""
        from twisted.internet import task
        self._polling_task = task.LoopingCall(self._update_stats, spider)
        self._polling_task.start(2.0)

    def _update_stats(self, spider):
        if not self.crawler or not self.crawler.stats:
            return
        stats = self.crawler.stats.get_stats()
        engine = self.crawler.engine

        with self._lock:
            # 如果爬虫已经标记为 finished，说明已经关闭，不再覆盖状态
            if spider.name in self._stats and self._stats[spider.name].get('status') == 'finished':
                return

        # 如果引擎已停止，不再更新
        if not engine.running:
            return

        status = 'paused' if engine.paused else 'running'
        with self._lock:
            if spider.name in self._stats:
                self._stats[spider.name].update({
                    'status': status,
                    'item_scraped_count': stats.get('item_scraped_count', 0),
                    'request_count': stats.get('downloader/request_count', 0),
                    'response_count': stats.get('downloader/response_count', 0),
                    'error_count': stats.get('log_count/ERROR', 0),
                })
    # ==================== 历史记录管理 ====================

    def _save_history(self, spider_name):
        with self._lock:
            if spider_name not in self._stats:
                return
            record = dict(self._stats[spider_name])

        history = self._load_history()
        if spider_name not in history:
            history[spider_name] = []
        history[spider_name].append(record)

        try:
            with open(self.history_file, 'w', encoding='utf-8') as f:
                json.dump(history, f, ensure_ascii=False, indent=2)
        except OSError as e:
            logger.error(f"Monitor: failed to save history: {e}")

    def _load_history(self):
        if not Path(self.history_file).exists():
            return {}
        try:
            with open(self.history_file, 'r', encoding='utf-8') as f:
                return json.load(f)
        except (OSError, json.JSONDecodeError):
            return {}

    # ==================== 公共接口 ====================

    @classmethod
    def get_stats(cls):
        with cls._lock:
            return dict(cls._stats)

    @classmethod
    def get_history(cls):
        ext = cls._get_instance()
        if ext:
            return ext._load_history()
        return {}

    @classmethod
    def stop_spider(cls):
        ext = cls._get_instance()
        if not ext or not ext.crawler:
            return False
        engine = ext.crawler.engine
        if not engine or not engine.spider:
            return False
        try:
            # 将协程投递到 Scrapy 的 asyncio 事件循环中执行
            from twisted.internet import reactor
            reactor.callFromThread(engine.close_spider, spider=engine.spider, reason='stopped_by_user')
            return True
        except Exception as e:
            logger.error(f"Failed to stop spider: {e}")
            return False

    _instance = None

    @classmethod
    def _set_instance(cls, instance):
        cls._instance = instance

    @classmethod
    def _get_instance(cls):
        return cls._instance

    # ==================== Web 服务启动 ====================

    def _start_web_server(self):
        MonitorExtension._set_instance(self)

        from .webui import create_app
        app = create_app()

        thread = threading.Thread(
            target=app.run,
            kwargs={
                'host': '0.0.0.0',
                'port': self.web_port,
                'debug': False,
                'use_reloader': False,
            },
            daemon=True,
        )
        thread.start()
        logger.info(f"Monitor: Web UI started at http://localhost:{self.web_port}")