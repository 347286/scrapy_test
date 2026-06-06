"""
Flask Web 应用：提供监控 API 和面板页面
"""

import json
from datetime import datetime
from pathlib import Path

from flask import Flask, jsonify, render_template_string, request

TEMPLATE_DIR = Path(__file__).parent / 'templates'
DASHBOARD_TEMPLATE = (TEMPLATE_DIR / 'dashboard.html').read_text(encoding='utf-8')


def create_app():
    app = Flask(__name__)

    @app.route('/')
    def index():
        return render_template_string(DASHBOARD_TEMPLATE)

    @app.route('/api/stats')
    def api_stats():
        from .monitor import MonitorExtension
        stats = MonitorExtension.get_stats()
        return jsonify({
            'success': True,
            'data': stats,
            'timestamp': datetime.now().isoformat(),
        })

    @app.route('/api/history')
    def api_history():
        from .monitor import MonitorExtension
        history = MonitorExtension.get_history()
        return jsonify({
            'success': True,
            'data': history,
            'timestamp': datetime.now().isoformat(),
        })

    @app.route('/api/spider/pause', methods=['POST'])
    def api_pause():
        from .monitor import MonitorExtension
        ext = MonitorExtension._get_instance()
        if ext and ext.crawler and ext.crawler.engine:
            ext.crawler.engine.pause()
            return jsonify({'success': True, 'message': 'Spider paused'})
        return jsonify({'success': False, 'message': 'No spider running'}), 400

    @app.route('/api/spider/resume', methods=['POST'])
    def api_resume():
        from .monitor import MonitorExtension
        ext = MonitorExtension._get_instance()
        if ext and ext.crawler and ext.crawler.engine:
            ext.crawler.engine.unpause()
            return jsonify({'success': True, 'message': 'Spider resumed'})
        return jsonify({'success': False, 'message': 'No spider running'}), 400

    @app.route('/api/spider/stop', methods=['POST'])
    def api_stop():
        from .monitor import MonitorExtension
        if MonitorExtension.stop_spider():
            return jsonify({'success': True, 'message': 'Spider stopping'})
        return jsonify({'success': False, 'message': 'No spider to stop'}), 400

    return app