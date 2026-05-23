"""
Spider Middleware manager

See documentation in docs/topics/spider-middleware.rst
"""
"""
Spider Middleware manager

See documentation in docs/topics/spider-middleware.rst

爬虫中间件管理器：管理所有爬虫中间件，负责在引擎和爬虫之间处理请求和响应。
中间件可以插入自定义逻辑，例如修改请求、处理异常、过滤输出等。
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Callable, Coroutine, Iterable
from functools import wraps
from inspect import isasyncgenfunction
from itertools import islice
from typing import TYPE_CHECKING, Any, TypeAlias, TypeVar, cast
from warnings import warn

from twisted.python.failure import Failure

from scrapy import Request, Spider
from scrapy.exceptions import ScrapyDeprecationWarning, _InvalidOutput
from scrapy.http import Response
from scrapy.middleware import MiddlewareManager
from scrapy.utils.asyncgen import as_async_generator
from scrapy.utils.conf import build_component_list
from scrapy.utils.defer import (
    _defer_sleep_async,
    deferred_from_coro,
    maybe_deferred_to_future,
)
from scrapy.utils.python import MutableAsyncChain, global_object_name

if TYPE_CHECKING:
    from twisted.internet.defer import Deferred

    from scrapy.settings import BaseSettings


logger = logging.getLogger(__name__)

# 泛型变量，用于表示中间件处理的数据类型

_T = TypeVar("_T")

# 定义爬虫中间件中 scrape 函数的类型别名
ScrapeFunc: TypeAlias = Callable[
    [Response | Failure, Request],
    Coroutine[Any, Any, Iterable[_T] | AsyncIterator[_T]],
]


class SpiderMiddlewareManager(MiddlewareManager):
    """爬虫中间件管理器，继承自通用的 MiddlewareManager。"""
    component_name = "spider middleware"

    @classmethod
    def _get_mwlist_from_settings(cls, settings: BaseSettings) -> list[Any]:
        """从设置中加载中间件列表，按照优先级排序。"""
        return build_component_list(
            settings.get_component_priority_dict_with_base("SPIDER_MIDDLEWARES")
        )

    def _add_middleware(self, mw: Any) -> None:
        """将一个中间件实例注册到管理器中，收集其各种处理方法。"""
        # 注册 process_spider_input 方法（处理进入爬虫的响应）
        if hasattr(mw, "process_spider_input"):
            self.methods["process_spider_input"].append(mw.process_spider_input)
            self._check_mw_method_spider_arg(mw.process_spider_input)

        # 注册 process_start 方法（处理爬虫启动阶段）
        if hasattr(mw, "process_start"):
            self.methods["process_start"].appendleft(mw.process_start)

        # 获取并注册 process_spider_output 方法（处理爬虫的输出）
        process_spider_output = self._get_process_spider_output(mw)
        self.methods["process_spider_output"].appendleft(process_spider_output)
        if process_spider_output is not None:
            self._check_mw_method_spider_arg(process_spider_output)

        # 注册 process_spider_exception 方法（处理爬虫的异常）
        process_spider_exception = getattr(mw, "process_spider_exception", None)
        self.methods["process_spider_exception"].appendleft(process_spider_exception)
        if process_spider_exception is not None:
            self._check_mw_method_spider_arg(process_spider_exception)

    async def _process_spider_input(
        self,
        scrape_func: ScrapeFunc[_T],
        response: Response,
        request: Request,
    ) -> Iterable[_T] | AsyncIterator[_T]:
        """
        依次执行所有 process_spider_input 中间件方法。
        如果某个中间件抛出异常，则直接调用 scrape_func 并传递 Failure 对象。
        否则，正常调用 scrape_func 处理响应。
        """
        for method in self.methods["process_spider_input"]:
            method = cast("Callable", method)
            try:
                # 根据中间件是否需要 spider 参数来调用
                if method in self._mw_methods_requiring_spider:
                    result = method(response=response, spider=self._spider)
                else:
                    result = method(response=response)
                if result is not None:
                    # process_spider_input 只能返回 None 或抛出异常
                    msg = (
                        f"{global_object_name(method)} must return None "
                        f"or raise an exception, got {type(result)}"
                    )
                    raise _InvalidOutput(msg)
            except _InvalidOutput:
                raise
            except Exception:
                # 中间件异常，将 Failure 传递给 scrape_func
                return await scrape_func(Failure(), request)
        # 所有中间件处理完毕，正常调用 scrape_func
        return await scrape_func(response, request)

    async def _evaluate_iterable(
        self,
        response: Response,
        iterable: AsyncIterator[_T],
        exception_processor_index: int,
        recover_to: MutableAsyncChain[_T],
    ) -> AsyncIterator[_T]:
        """
        安全地迭代一个异步迭代器，如果发生异常，调用异常处理链。
        异常处理结果会存入 recover_to，以便后续继续处理。
        """
        try:
            async for r in iterable:
                yield r
        except Exception as ex:
            # 发生异常时，调用异常处理链，并将结果追加到 recover_to
            exception_result: MutableAsyncChain[_T] = self._process_spider_exception(
                response, ex, exception_processor_index
            )
            recover_to.extend(exception_result)

    def _process_spider_exception(
        self,
        response: Response,
        exception: Exception,
        start_index: int = 0,
    ) -> MutableAsyncChain[_T]:
        """
        处理爬虫运行过程中抛出的异常。
        依次调用后续的 process_spider_exception 中间件方法。
        如果某个中间件返回了一个可迭代对象（或异步迭代器），
        则将其送入 process_spider_output 链继续处理，并停止异常处理。
        """
        # 不处理 _InvalidOutput 异常，直接抛出

        # don't handle _InvalidOutput exception
        if isinstance(exception, _InvalidOutput):
            raise exception
        # 从 start_index 开始遍历异常处理方法链
        method_list = islice(
            self.methods["process_spider_exception"], start_index, None
        )
        for method_index, method in enumerate(method_list, start=start_index):
            if method is None:
                continue
            if method in self._mw_methods_requiring_spider:
                result = method(
                    response=response, exception=exception, spider=self._spider
                )
            else:
                result = method(response=response, exception=exception)
            # 如果返回了可迭代对象，代表中间件想要恢复爬取
            if isinstance(result, (Iterable, AsyncIterator)):
                # stop exception handling by handing control over to the
                # process_spider_output chain if an iterable has been returned
                if isinstance(result, Iterable):
                    result = as_async_generator(result)
                return self._process_spider_output(response, result, method_index + 1)
            if result is None:
                continue
            msg = (
                f"{global_object_name(method)} must return None "
                f"or an iterable, got {type(result)}"
            )
            raise _InvalidOutput(msg)
        # 所有中间件都没有处理异常，重新抛出
        raise exception

    def _process_spider_output(
        self,
        response: Response,
        result: AsyncIterator[_T],
        start_index: int = 0,
    ) -> MutableAsyncChain[_T]:

        """
       处理爬虫的输出（Item 或 Request）。
       依次调用 process_spider_output 中间件链。
       recovered 用于存放由异常处理恢复的数据。
       """

        # items in this iterable do not need to go through the process_spider_output
        # chain, they went through it already from the process_spider_exception method
        recovered: MutableAsyncChain[_T] = MutableAsyncChain()
        method_list = islice(self.methods["process_spider_output"], start_index, None)
        for method_index, method in enumerate(method_list, start=start_index):
            if method is None:
                continue
            if method in self._mw_methods_requiring_spider:
                result = method(response=response, result=result, spider=self._spider)
            else:
                result = method(response=response, result=result)
            # 用 _evaluate_iterable 包裹，捕获异常
            result = self._evaluate_iterable(
                response, result, method_index + 1, recovered
            )
        # 将处理后的结果与恢复的数据合并
        return MutableAsyncChain(result, recovered)

    async def _process_callback_output(
        self, response: Response, result: AsyncIterator[_T]
    ) -> MutableAsyncChain[_T]:
        """
        处理来自回调函数的输出。
        先经过异常处理包装，再经过 process_spider_output 链。
        """
        recovered: MutableAsyncChain[_T] = MutableAsyncChain()
        result = self._evaluate_iterable(response, result, 0, recovered)
        result = self._process_spider_output(response, result)
        return MutableAsyncChain(result, recovered)

    def scrape_response(
        self,
        scrape_func: Callable[
            [Response | Failure, Request],
            Deferred[Iterable[_T] | AsyncIterator[_T]],
        ],
        response: Response,
        request: Request,
        spider: Spider,
    ) -> Deferred[MutableAsyncChain[_T]]:  # pragma: no cover
        """
        旧版本的方法，已废弃，调用 scrape_response_async 实现。
        """
        warn(
            "SpiderMiddlewareManager.scrape_response() is deprecated, use scrape_response_async() instead",
            ScrapyDeprecationWarning,
            stacklevel=2,
        )

        @wraps(scrape_func)
        async def scrape_func_wrapped(
            response: Response | Failure, request: Request
        ) -> Iterable[_T] | AsyncIterator[_T]:
            return await maybe_deferred_to_future(scrape_func(response, request))

        self._set_compat_spider(spider)
        return deferred_from_coro(
            self.scrape_response_async(scrape_func_wrapped, response, request)
        )

    async def scrape_response_async(
        self,
        scrape_func: ScrapeFunc[_T],
        response: Response,
        request: Request,
    ) -> MutableAsyncChain[_T]:
        """
        异步抓取响应：先经过 process_spider_input 链，
        然后处理回调输出，若发生异常则进入异常处理链。
        """
        if not self.crawler:
            raise RuntimeError(
                "scrape_response_async() called on a SpiderMiddlewareManager"
                " instance created without a crawler."
            )
        try:
            # 先通过 process_spider_input 中间件处理
            it: Iterable[_T] | AsyncIterator[_T] = await self._process_spider_input(
                scrape_func, response, request
            )
            # 将普通可迭代对象转为异步迭代器
            ait = it if isinstance(it, AsyncIterator) else as_async_generator(it)
            # 再通过 process_spider_output 链处理
            return await self._process_callback_output(response, ait)
        except Exception as ex:
            # 顶层异常处理：延迟后进入异常处理链
            await _defer_sleep_async()
            return self._process_spider_exception(response, ex)

    async def process_start(
        self, spider: Spider | None = None
    ) -> AsyncIterator[Any] | None:
        """
        处理爬虫启动阶段，调用所有中间件的 process_start 方法，
        并返回启动产生的初始请求/Item 迭代器。
        """
        if spider:
            if self.crawler:
                msg = (
                    "Passing a spider argument to SpiderMiddlewareManager.process_start() is deprecated"
                    " and the passed value is ignored."
                )
            else:
                msg = (
                    "Passing a spider argument to SpiderMiddlewareManager.process_start() is deprecated,"
                    " SpiderMiddlewareManager should be instantiated with a Crawler instance instead."
                )
            warn(msg, category=ScrapyDeprecationWarning, stacklevel=2)
            self._set_compat_spider(spider)
        # 调用爬虫的 start 方法，获得初始迭代器
        start = self._spider.start()
        # 经过 process_start 中间件链处理
        return await self._process_chain("process_start", start)

    # This method is only needed until _async compatibility methods are removed.
    @staticmethod
    def _get_process_spider_output(mw: Any) -> Callable | None:
        """
        从中间件实例中获取合适的 process_spider_output 方法。
        兼容旧的同步写法和新的异步写法，并进行一致性检查。
        """
        normal_method: Callable | None = getattr(mw, "process_spider_output", None)
        async_method: Callable | None = getattr(mw, "process_spider_output_async", None)
        if not async_method:
            # 没有 async 版本，则必须提供异步生成器函数
            if normal_method and not isasyncgenfunction(normal_method):
                raise TypeError(
                    f"Middleware {global_object_name(mw.__class__)} doesn't support"
                    f" asynchronous spider output. Its process_spider_output() method"
                    f" should be an async generator function or it should additionally"
                    f" define a process_spider_output_async() method."
                )
            return normal_method
        # 有 async_method 但没有 normal_method
        if not normal_method:
            logger.error(
                f"Middleware {global_object_name(mw.__class__)} has"
                f" process_spider_output_async() without process_spider_output(),"
                f" skipping this method. Please rename it to process_spider_output()."
            )
            return None
        # async_method 不是异步生成器函数
        if not isasyncgenfunction(async_method):
            logger.error(
                f"{global_object_name(async_method)} is not "
                f"an async generator function, skipping this method."
            )
            return normal_method
        # normal_method 也是异步生成器函数时，两者冲突
        if isasyncgenfunction(normal_method):
            logger.error(
                f"{global_object_name(normal_method)} is an async "
                f"generator function while process_spider_output_async() exists, "
                f"skipping both methods. Please remove process_spider_output_async()."
            )
            return None
        # 正常情况：使用 async_method
        return async_method
