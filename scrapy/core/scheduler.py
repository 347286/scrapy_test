"""
调度器模块：负责管理请求队列，决定下一个要下载的 URL。

调度器从引擎接收请求，存入队列，并在引擎需要时返回下一个请求。
支持内存队列和磁盘队列两种存储方式，以及请求去重过滤。
"""

from __future__ import annotations

import json
import logging
from abc import abstractmethod
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

# 解决 Sphinx 文档工具的兼容性问题
# working around https://github.com/sphinx-doc/sphinx/issues/10400
from twisted.internet.defer import Deferred  # noqa: TC002

from scrapy.spiders import Spider  # noqa: TC001
from scrapy.utils.job import job_dir
from scrapy.utils.misc import build_from_crawler, load_object

if TYPE_CHECKING:
    # queuelib 是 Scrapy 使用的队列库，提供 FIFO/LIFO 等队列实现
    # requires queuelib >= 1.6.2
    from queuelib.queue import BaseQueue

    # typing.Self 需要 Python 3.11+，这里从 typing_extensions 导入
    # typing.Self requires Python 3.11
    from typing_extensions import Self

    from scrapy.crawler import Crawler
    from scrapy.dupefilters import BaseDupeFilter
    from scrapy.http.request import Request
    from scrapy.pqueues import ScrapyPriorityQueue
    from scrapy.statscollectors import StatsCollector


logger = logging.getLogger(__name__)


class BaseSchedulerMeta(type):
    """
    Metaclass to check scheduler classes against the necessary interface
    """

    """
    调度器基类的元类，用于检查调度器子类是否实现了必要的接口方法。

    通过 __subclasscheck__ 方法，在类定义时就能验证子类是否实现了
    has_pending_requests、enqueue_request 和 next_request 这三个核心方法。
    """

    def __instancecheck__(cls, instance: Any) -> bool:
        # 检查某个实例是否属于这个类（或其子类）
        return cls.__subclasscheck__(type(instance))

    def __subclasscheck__(cls, subclass: type) -> bool:
        # 检查子类是否实现了调度器必需的三个方法
        return (
            hasattr(subclass, "has_pending_requests")
            and callable(subclass.has_pending_requests)
            and hasattr(subclass, "enqueue_request")
            and callable(subclass.enqueue_request)
            and hasattr(subclass, "next_request")
            and callable(subclass.next_request)
        )


class BaseScheduler(metaclass=BaseSchedulerMeta):
    """The scheduler component is responsible for storing requests received
    from the engine, and feeding them back upon request (also to the engine).

    The original sources of said requests are:

    * Spider: ``start`` method, requests created for URLs in the ``start_urls`` attribute, request callbacks
    * Spider middleware: ``process_spider_output`` and ``process_spider_exception`` methods
    * Downloader middleware: ``process_request``, ``process_response`` and ``process_exception`` methods

    The order in which the scheduler returns its stored requests (via the ``next_request`` method)
    plays a great part in determining the order in which those requests are downloaded. See :ref:`request-order`.

    The methods defined in this class constitute the minimal interface that the Scrapy engine will interact with.
    """

    """
    调度器基类，定义了引擎与调度器交互的最小接口。

    调度器负责存储从引擎接收的请求，并在引擎需要时返回下一个请求。
    请求的来源包括：
    * Spider 的 start 方法、start_urls 属性、回调函数
    * 爬虫中间件的 process_spider_output 和 process_spider_exception 方法
    * 下载器中间件的 process_request、process_response 和 process_exception 方法

    next_request 方法返回请求的顺序决定了下载的顺序。
    """

    @classmethod
    def from_crawler(cls, crawler: Crawler) -> Self:
        """
        Factory method which receives the current :class:`~scrapy.crawler.Crawler` object as argument.
        """

        """
        工厂方法，接收 Crawler 对象作为参数，创建调度器实例。
        子类可以重写此方法来从 settings 中读取配置。
        """

        return cls()

    def open(self, spider: Spider) -> Deferred[None] | None:
        """
        Called when the spider is opened by the engine. It receives the spider
        instance as argument and it's useful to execute initialization code.

        :param spider: the spider object for the current crawl
        :type spider: :class:`~scrapy.spiders.Spider`
        """
        """
        当引擎打开爬虫时调用。接收爬虫实例作为参数，用于执行初始化代码。

        :param spider: 当前爬虫对象
        """


    def close(self, reason: str) -> Deferred[None] | None:
        """
        Called when the spider is closed by the engine. It receives the reason why the crawl
        finished as argument and it's useful to execute cleaning code.

        :param reason: a string which describes the reason why the spider was closed
        :type reason: :class:`str`
        """
        """
        当引擎关闭爬虫时调用。接收关闭原因作为参数，用于执行清理代码。

        :param reason: 描述爬虫关闭原因的字符串
        """

    @abstractmethod
    def has_pending_requests(self) -> bool:
        """
        ``True`` if the scheduler has enqueued requests, ``False`` otherwise
        """

        """
        如果调度器中还有待处理的请求，返回 True，否则返回 False。
        这是一个抽象方法，子类必须实现。
        """

        raise NotImplementedError

    @abstractmethod
    def enqueue_request(self, request: Request) -> bool:
        """
        Process a request received by the engine.

        Return ``True`` if the request is stored correctly, ``False`` otherwise.

        If ``False``, the engine will fire a ``request_dropped`` signal, and
        will not make further attempts to schedule the request at a later time.
        For reference, the default Scrapy scheduler returns ``False`` when the
        request is rejected by the dupefilter.
        """
        """
        处理引擎接收到的请求。

        如果请求被成功存储，返回 True；否则返回 False。
        返回 False 时，引擎会触发 request_dropped 信号，并不会再尝试调度该请求。
        默认的 Scrapy 调度器在请求被去重过滤器拒绝时返回 False。
        """

        raise NotImplementedError

    @abstractmethod
    def next_request(self) -> Request | None:
        """
        Return the next :class:`~scrapy.Request` to be processed, or ``None``
        to indicate that there are no requests to be considered ready at the moment.

        Returning ``None`` implies that no request from the scheduler will be sent
        to the downloader in the current reactor cycle. The engine will continue
        calling ``next_request`` until ``has_pending_requests`` is ``False``.
        """

        """
        返回下一个待处理的 Request，如果没有就绪的请求则返回 None。

        返回 None 表示当前调度器没有请求可以发送给下载器。
        引擎会持续调用 next_request 直到 has_pending_requests 返回 False。
        """

        raise NotImplementedError


class Scheduler(BaseScheduler):
    r"""Default scheduler.

    Requests are stored into priority queues
    (:setting:`SCHEDULER_PRIORITY_QUEUE`) that sort requests by
    :attr:`~scrapy.http.Request.priority`.

    By default, a single, memory-based priority queue is used for all requests.
    When using :setting:`JOBDIR`, a disk-based priority queue is also created,
    and only unserializable requests are stored in the memory-based priority
    queue. For a given priority value, requests in memory take precedence over
    requests in disk.

    Each priority queue stores requests in separate internal queues, one per
    priority value. The memory priority queue uses
    :setting:`SCHEDULER_MEMORY_QUEUE` queues, while the disk priority queue
    uses :setting:`SCHEDULER_DISK_QUEUE` queues. The internal queues determine
    :ref:`request order <request-order>` when requests have the same priority.
    :ref:`Start requests <start-requests>` are stored into separate internal
    queues by default, and :ref:`ordered differently <start-request-order>`.

    Duplicate requests are filtered out with an instance of
    :setting:`DUPEFILTER_CLASS`.

    .. _request-order:

    Request order
    =============

    With default settings, pending requests are stored in a LIFO_ queue
    (:ref:`except for start requests <start-request-order>`). As a result,
    crawling happens in `DFO order`_, which is usually the most convenient
    crawl order. However, you can enforce :ref:`BFO <bfo>` or :ref:`a custom
    order <custom-request-order>` (:ref:`except for the first few requests
    <concurrency-v-order>`).

    .. _LIFO: https://en.wikipedia.org/wiki/Stack_(abstract_data_type)
    .. _DFO order: https://en.wikipedia.org/wiki/Depth-first_search

    .. _start-request-order:

    Start request order
    -------------------

    :ref:`Start requests <start-requests>` are sent in the order they are
    yielded from :meth:`~scrapy.Spider.start`, and given the same
    :attr:`~scrapy.http.Request.priority`, other requests take precedence over
    start requests.

    You can set :setting:`SCHEDULER_START_MEMORY_QUEUE` and
    :setting:`SCHEDULER_START_DISK_QUEUE` to ``None`` to handle start requests
    the same as other requests when it comes to order and priority.


    .. _bfo:

    Crawling in BFO order
    ---------------------

    If you do want to crawl in `BFO order`_, you can do it by setting the
    following :ref:`settings <topics-settings>`:

    | :setting:`DEPTH_PRIORITY` = ``1``
    | :setting:`SCHEDULER_DISK_QUEUE` =
      ``"scrapy.squeues.PickleFifoDiskQueue"``
    | :setting:`SCHEDULER_MEMORY_QUEUE` = ``"scrapy.squeues.FifoMemoryQueue"``

    .. _BFO order: https://en.wikipedia.org/wiki/Breadth-first_search


    .. _custom-request-order:

    Crawling in a custom order
    --------------------------

    You can manually set :attr:`~scrapy.http.Request.priority` on requests to
    force a specific request order.


    .. _concurrency-v-order:

    Concurrency affects order
    -------------------------

    While pending requests are below the configured values of
    :setting:`CONCURRENT_REQUESTS`, :setting:`CONCURRENT_REQUESTS_PER_DOMAIN`
    or :setting:`CONCURRENT_REQUESTS_PER_IP`, those requests are sent
    concurrently.

    As a result, the first few requests of a crawl may not follow the desired
    order. Lowering those settings to ``1`` enforces the desired order except
    for the very first request, but it significantly slows down the crawl as a
    whole.

    Job directory contents
    ======================

    .. warning:: The files that this class generates in the :ref:`job directory
        <job-dir>` are an implementation detail, and may change without a
        warning in a future version of Scrapy. Do not rely on the following
        information for anything other than debugging purposes.

    When using :setting:`JOBDIR`, this scheduler class:

    -   Creates a directory named ``requests.queue`` inside the :ref:`job
        directory <job-dir>`, meant to keep track of all requests stored in
        the scheduler (i.e. not downloaded yet).

    -   Generates inside that directory an ``active.json`` file with a JSON
        representation of the state (``startprios``) of
        :setting:`SCHEDULER_PRIORITY_QUEUE`.

        The file is generated whenever the job stops (cleanly) and is loaded
        when resuming the job.

    -   Instantiates the configured :setting:`SCHEDULER_PRIORITY_QUEUE` with
        ``requests.queue/`` as persistence directory (*key*) and
        :setting:`SCHEDULER_DISK_QUEUE` as *downstream_queue_cls*. The priority
        queue may create additional files and directories inside that
        directory, directly or though instances of
        :setting:`SCHEDULER_DISK_QUEUE`.

    This scheduler class also uses the configured :setting:`DUPEFILTER_CLASS`,
    which may also write data inside the job directory.
    """

    """
    Scrapy 默认的调度器实现。

    请求按优先级存储在优先级队列中（由 SCHEDULER_PRIORITY_QUEUE 设置指定），
    队列根据 Request.priority 属性对请求进行排序。

    默认情况下，所有请求使用一个基于内存的优先级队列。
    当设置了 JOBDIR（任务目录）时，还会创建一个基于磁盘的优先级队列，
    只有不可序列化的请求才会存储在内存队列中。
    对于相同优先级，内存中的请求优先于磁盘中的请求。

    每个优先级队列内部为每个优先级值维护独立的内部队列。
    内存队列使用 SCHEDULER_MEMORY_QUEUE 设置指定的队列类型，
    磁盘队列使用 SCHEDULER_DISK_QUEUE 设置指定的队列类型。

    重复请求由 DUPEFILTER_CLASS 设置指定的去重过滤器实例进行过滤。
    """

    @classmethod
    def from_crawler(cls, crawler: Crawler) -> Self:
        # 从爬虫设置中加载去重过滤器类
        dupefilter_cls = load_object(crawler.settings["DUPEFILTER_CLASS"])
        # 使用工厂方法创建调度器实例，传入所有必要的配置
        return cls(
            dupefilter=build_from_crawler(dupefilter_cls, crawler),
            jobdir=job_dir(crawler.settings),
            dqclass=load_object(crawler.settings["SCHEDULER_DISK_QUEUE"]),
            mqclass=load_object(crawler.settings["SCHEDULER_MEMORY_QUEUE"]),
            logunser=crawler.settings.getbool("SCHEDULER_DEBUG"),
            stats=crawler.stats,
            pqclass=load_object(crawler.settings["SCHEDULER_PRIORITY_QUEUE"]),
            crawler=crawler,
        )

    def __init__(
        self,
        dupefilter: BaseDupeFilter,
        jobdir: str | None = None,
        dqclass: type[BaseQueue] | None = None,
        mqclass: type[BaseQueue] | None = None,
        logunser: bool = False,
        stats: StatsCollector | None = None,
        pqclass: type[ScrapyPriorityQueue] | None = None,
        crawler: Crawler | None = None,
    ):
        """Initialize the scheduler.

        :param dupefilter: An object responsible for checking and filtering duplicate requests.
                        The value for the :setting:`DUPEFILTER_CLASS` setting is used by default.
        :type dupefilter: :class:`scrapy.dupefilters.BaseDupeFilter` instance or similar:
                        any class that implements the `BaseDupeFilter` interface

        :param jobdir: The path of a directory to be used for persisting the crawl's state.
                    The value for the :setting:`JOBDIR` setting is used by default.
                    See :ref:`topics-jobs`.
        :type jobdir: :class:`str` or ``None``

        :param dqclass: A class to be used as persistent request queue.
                        The value for the :setting:`SCHEDULER_DISK_QUEUE` setting is used by default.
        :type dqclass: class

        :param mqclass: A class to be used as non-persistent request queue.
                        The value for the :setting:`SCHEDULER_MEMORY_QUEUE` setting is used by default.
        :type mqclass: class

        :param logunser: A boolean that indicates whether or not unserializable requests should be logged.
                        The value for the :setting:`SCHEDULER_DEBUG` setting is used by default.
        :type logunser: bool

        :param stats: A stats collector object to record stats about the request scheduling process.
                    The value for the :setting:`STATS_CLASS` setting is used by default.
        :type stats: :class:`scrapy.statscollectors.StatsCollector` instance or similar:
                    any class that implements the `StatsCollector` interface

        :param pqclass: A class to be used as priority queue for requests.
                        The value for the :setting:`SCHEDULER_PRIORITY_QUEUE` setting is used by default.
        :type pqclass: class

        :param crawler: The crawler object corresponding to the current crawl.
        :type crawler: :class:`scrapy.crawler.Crawler`
        """
        """
        初始化调度器。

        :param dupefilter: 负责检查和过滤重复请求的对象
        :param jobdir: 用于持久化爬虫状态的目录路径，对应 JOBDIR 设置
        :param dqclass: 用作持久化请求队列的类，对应 SCHEDULER_DISK_QUEUE 设置
        :param mqclass: 用作非持久化请求队列的类，对应 SCHEDULER_MEMORY_QUEUE 设置
        :param logunser: 是否记录不可序列化请求的日志
        :param stats: 统计收集器，用于记录请求调度过程的统计数据
        :param pqclass: 用作请求优先级队列的类
        :param crawler: 当前爬虫的 Crawler 对象
        """

        self.df: BaseDupeFilter = dupefilter                                    # 去重过滤器
        self.dqdir: str | None = self._dqdir(jobdir)                            # 磁盘队列的存储目录
        self.pqclass: type[ScrapyPriorityQueue] | None = pqclass                # 优先级队列类
        self.dqclass: type[BaseQueue] | None = dqclass                          # 磁盘队列类
        self.mqclass: type[BaseQueue] | None = mqclass                          # 内存队列类
        self.logunser: bool = logunser                                          # 是否记录不可序列化请求
        self.stats: StatsCollector | None = stats                               # 统计收集器
        self.crawler: Crawler | None = crawler                                  # 爬虫对象
        self._sdqclass: type[BaseQueue] | None = self._get_start_queue_cls(
            crawler, "DISK"
        )   # 起始请求的磁盘队列类
        self._smqclass: type[BaseQueue] | None = self._get_start_queue_cls(
            crawler, "MEMORY"
        )   # 起始请求的内存队列类

    def _get_start_queue_cls(
        self, crawler: Crawler | None, queue: str
    ) -> type[BaseQueue] | None:
        # 从设置中获取起始请求的队列类（DISK 或 MEMORY）
        if crawler is None:
            return None
        cls = crawler.settings[f"SCHEDULER_START_{queue}_QUEUE"]
        if not cls:
            return None
        return cast("type[BaseQueue]", load_object(cls))

    def has_pending_requests(self) -> bool:
        # 判断是否还有待处理的请求：队列长度大于 0
        return len(self) > 0

    def open(self, spider: Spider) -> Deferred[None] | None:
        """
        (1) initialize the memory queue
        (2) initialize the disk queue if the ``jobdir`` attribute is a valid directory
        (3) return the result of the dupefilter's ``open`` method
        """
        """
        打开调度器：
        (1) 初始化内存队列
        (2) 如果设置了 jobdir，初始化磁盘队列
        (3) 调用去重过滤器的 open 方法
        """
        self.spider: Spider = spider
        self.mqs: ScrapyPriorityQueue = self._mq()  # 创建内存优先级队列
        self.dqs: ScrapyPriorityQueue | None = self._dq() if self.dqdir else None  # 创建磁盘优先级队列（如果有 jobdir）
        return self.df.open()  # 打开去重过滤器

    def close(self, reason: str) -> Deferred[None] | None:
        """
        (1) dump pending requests to disk if there is a disk queue
        (2) return the result of the dupefilter's ``close`` method
        """

        """
        关闭调度器：
        (1) 如果有磁盘队列，将待处理请求持久化到磁盘
        (2) 调用去重过滤器的 close 方法
        """
        if self.dqs is not None:
            state = self.dqs.close()                  # 关闭磁盘队列并获取状态
            assert isinstance(self.dqdir, str)
            self._write_dqs_state(self.dqdir, state)  # 将状态写入 active.json 文件
        return self.df.close(reason)   # 关闭去重过滤器

    def enqueue_request(self, request: Request) -> bool:
        """
        Unless the received request is filtered out by the Dupefilter, attempt to push
        it into the disk queue, falling back to pushing it into the memory queue.

        Increment the appropriate stats, such as: ``scheduler/enqueued``,
        ``scheduler/enqueued/disk``, ``scheduler/enqueued/memory``.

        Return ``True`` if the request was stored successfully, ``False`` otherwise.
        """

        """
        将请求加入队列。

        首先检查请求是否被去重过滤器过滤掉。
        如果未被过滤，先尝试存入磁盘队列，失败则存入内存队列。
        更新相应的统计数据（scheduler/enqueued 等）。

        返回 True 表示请求被成功存储，False 表示被过滤掉。
        """
        # 如果请求没有被标记为"不过滤"，并且去重过滤器认为这个请求已经见过，则丢弃
        if not request.dont_filter and self.df.request_seen(request):
            self.df.log(request, self.spider)
            return False
        # 尝试将请求推入磁盘队列
        dqok = self._dqpush(request)
        assert self.stats is not None
        if dqok:
            self.stats.inc_value("scheduler/enqueued/disk") # 统计：磁盘入队数
        else:
            # 如果磁盘队列不可用或请求不可序列化，推入内存队列
            self._mqpush(request)
            self.stats.inc_value("scheduler/enqueued/memory")# 统计：内存入队数
        self.stats.inc_value("scheduler/enqueued")# 统计：总入队数
        return True

    def next_request(self) -> Request | None:
        """
        Return a :class:`~scrapy.Request` object from the memory queue,
        falling back to the disk queue if the memory queue is empty.
        Return ``None`` if there are no more enqueued requests.

        Increment the appropriate stats, such as: ``scheduler/dequeued``,
        ``scheduler/dequeued/disk``, ``scheduler/dequeued/memory``.
        """

        """
        返回下一个待处理的请求。

        优先从内存队列中取请求，如果内存队列为空则从磁盘队列取。
        如果两个队列都为空，返回 None。

        更新相应的统计数据（scheduler/dequeued 等）。
        """
        request: Request | None = self.mqs.pop()   # 先从内存队列弹出请求
        assert self.stats is not None
        if request is not None:
            self.stats.inc_value("scheduler/dequeued/memory")   # 统计：内存出队数
        else:
            # 内存队列为空，尝试从磁盘队列取
            request = self._dqpop()
            if request is not None:
                self.stats.inc_value("scheduler/dequeued/disk")  # 统计：磁盘出队数
        if request is not None:
            self.stats.inc_value("scheduler/dequeued")   # 统计：总出队数
        return request

    def __len__(self) -> int:
        """
        Return the total amount of enqueued requests
        """

        """
        返回已入队请求的总数（内存队列 + 磁盘队列）
        """
        return len(self.dqs) + len(self.mqs) if self.dqs is not None else len(self.mqs)

    def _dqpush(self, request: Request) -> bool:
        """
        尝试将请求推入磁盘队列。
        如果磁盘队列不存在或请求不可序列化，返回 False。
        """
        if self.dqs is None:
            return False   # 没有磁盘队列，直接返回 False
        try:
            self.dqs.push(request)
        except ValueError as e:  # non serializable request  # 请求不可序列化（无法存入磁盘）
            if self.logunser:
                msg = (
                    "Unable to serialize request: %(request)s - reason:"
                    " %(reason)s - no more unserializable requests will be"
                    " logged (stats being collected)"
                )
                logger.warning(
                    msg,
                    {"request": request, "reason": e},
                    exc_info=True,
                    extra={"spider": self.spider},
                )
                self.logunser = False    # 只记录一次警告，避免日志刷屏
            assert self.stats is not None
            self.stats.inc_value("scheduler/unserializable")   # 统计：不可序列化请求数
            return False
        return True

    def _mqpush(self, request: Request) -> None:
        # 将请求推入内存队列（内存队列总是可用的）
        self.mqs.push(request)

    def _dqpop(self) -> Request | None:
        # 从磁盘队列弹出一个请求，如果没有磁盘队列则返回 None
        if self.dqs is not None:
            return self.dqs.pop()
        return None

    def _mq(self) -> ScrapyPriorityQueue:
        """Create a new priority queue instance, with in-memory storage"""
        """
        创建一个基于内存存储的优先级队列实例。
        内存队列用于存储不可序列化的请求，以及作为磁盘队列的补充。
        """
        assert self.crawler
        assert self.pqclass
        return build_from_crawler(
            self.pqclass,
            self.crawler,
            downstream_queue_cls=self.mqclass,    # 内部队列使用内存队列类
            key="",                               # 内存队列不需要存储路径
            start_queue_cls=self._smqclass,       # 起始请求的内存队列类
        )

    def _dq(self) -> ScrapyPriorityQueue:
        """Create a new priority queue instance, with disk storage"""
        """
        创建一个基于磁盘存储的优先级队列实例。
        磁盘队列用于持久化请求，支持暂停和恢复爬虫。
        """
        assert self.crawler
        assert self.dqdir
        assert self.pqclass
        state = self._read_dqs_state(self.dqdir)  # 读取上次保存的队列状态
        q = build_from_crawler(
            self.pqclass,
            self.crawler,
            downstream_queue_cls=self.dqclass,  # 内部队列使用磁盘队列类
            key=self.dqdir,                     # 磁盘队列的存储路径
            startprios=state,                   # 恢复上次的优先级状态
            start_queue_cls=self._sdqclass,     # 起始请求的磁盘队列类
        )
        if q:
            logger.info(
                "Resuming crawl (%(queuesize)d requests scheduled)",
                {"queuesize": len(q)},
                extra={"spider": self.spider},
            )
        return q

    def _dqdir(self, jobdir: str | None) -> str | None:
        """Return a folder name to keep disk queue state at"""
        """
        返回磁盘队列的存储目录路径。
        如果设置了 jobdir，在 jobdir 下创建 requests.queue 子目录。
        """
        if jobdir:
            dqdir = Path(jobdir, "requests.queue")
            if not dqdir.exists():
                dqdir.mkdir(parents=True)    # 如果目录不存在则创建
            return str(dqdir)
        return None

    def _read_dqs_state(self, dqdir: str) -> Any:
        """
        从 active.json 文件中读取磁盘队列的上次状态。
        这个状态记录了上次爬虫停止时各优先级队列的起始位置。
        """
        path = Path(dqdir, "active.json")
        if not path.exists():
            return ()# 文件不存在，返回空元组表示从头开始
        with path.open(encoding="utf-8") as f:
            return json.load(f)

    def _write_dqs_state(self, dqdir: str, state: Any) -> None:
        """
        将磁盘队列的当前状态写入 active.json 文件。
        这个状态会在下次恢复爬虫时被读取。
        """
        with Path(dqdir, "active.json").open("w", encoding="utf-8") as f:
            json.dump(state, f)
