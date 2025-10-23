# rule-engine/src/services/alert_dispatcher.py

import ssl
import json
import html
import smtplib
import logging
import requests
from typing import Dict, Any, Optional
from email.message import EmailMessage
from ..config import (
    EMAIL_ENABLED, EMAIL_SMTP_SERVER, EMAIL_SMTP_PORT, EMAIL_SENDER, EMAIL_RECIPIENT, EMAIL_PASSWORD,
    TELEGRAM_ENABLED, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
)

logger = logging.getLogger(__name__)

TELEGRAM_API_BASE = "https://api.telegram.org/bot"

class AlertDispatcher:
    """
    Отвечает за маршрутизацию и отправку фродовых оповещений
    во внешние системы (Telegram, Email), используя централизованную конфигурацию.
    """

    def __init__(self):
        
        self.email_enabled = EMAIL_ENABLED and bool(EMAIL_PASSWORD and EMAIL_RECIPIENT)
        self.email_config = {
            "smtp_server": EMAIL_SMTP_SERVER,
            "smtp_port": EMAIL_SMTP_PORT,
            "sender_email": EMAIL_SENDER,
            "recipient_email": EMAIL_RECIPIENT,
            "password": EMAIL_PASSWORD
        } if self.email_enabled else {}
        
        self.telegram_enabled = TELEGRAM_ENABLED and bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID)
        self.telegram_config = {
            "token": TELEGRAM_BOT_TOKEN, 
            "chat_id": TELEGRAM_CHAT_ID
        } if self.telegram_enabled else {}
        
        logger.info(f"Alert Dispatcher инициализирован. Telegram: {self.telegram_enabled}, Email: {self.email_enabled}")
        if self.email_enabled:
             logger.info(f"Email Dispatcher: Server={EMAIL_SMTP_SERVER}, Port={EMAIL_SMTP_PORT}")
        if self.telegram_enabled:
             logger.info("Telegram Dispatcher: Активен.")


    def dispatch(self, alert_data: Dict[str, Any]) -> bool:
        """
        Отправляет оповещение по всем включенным каналам.
        """
        success = False

        # 1. Отправка в Telegram
        if self.telegram_enabled:
            if self._send_to_telegram(alert_data):
                success = True

        # 2. Отправка Email
        if self.email_enabled:
            if self._send_to_email(alert_data):
                success = True

        if not success:
            if self.telegram_enabled or self.email_enabled:
                logger.warning(f"Оповещение для TX ID {alert_data.get('correlation_id')} не отправлено (сбой при отправке).")

        return success

    def _format_telegram_message(self, alert: Dict[str, Any]) -> str:
        """
        Форматирует сообщение для отправки в Telegram, используя HTML-разметку.
        """
        
        correlation_id = html.escape(alert.get('correlation_id', 'N/A'))
        timestamp = html.escape(alert.get('timestamp', 'N/A'))
        risk_score = alert.get('risk_score', 0)
        triggered_rules_html = ""
        for rule in alert.get('triggered_rules', []):
            rule_name_safe = html.escape(rule.get('rule_name', 'N/A'))
            description_safe = html.escape(rule.get('description', 'Нет деталей'))        
            triggered_rules_html += (
                f"• <b>{rule_name_safe}</b> (Score: {rule.get('score_impact', 0)}): {description_safe}\n"
            )

        message = (
            f"🚨 <b>ФРОД-АЛЕРТ СРАБОТАЛ</b> 🚨\n\n"
            f"<b>TX ID:</b> <code>{correlation_id}</code>\n"
            f"<b>Общий балл риска:</b> {risk_score}\n"
            f"<b>Время (UTC):</b> {timestamp}\n\n"
            f"<b>Сработавшие правила:</b>\n"
            f"{triggered_rules_html}\n"
            f"Для деталей проверьте панель администрирования."
        )

        return message.strip()

    def _send_to_telegram(self, alert: Dict[str, Any]) -> bool:
        """
        Отправка оповещения в Telegram через Bot API.
        """
        token = self.telegram_config["token"]
        chat_id = self.telegram_config["chat_id"]
        message = self._format_telegram_message(alert)
        url = f"{TELEGRAM_API_BASE}{token}/sendMessage"
        
        payload = {
            'chat_id': chat_id,
            'text': message,
            'parse_mode': 'HTML'
        }

        try:
            response = requests.post(url, data=payload, timeout=5)
            response.raise_for_status()
            logger.info(f"Telegram-оповещение для TX ID {alert.get('correlation_id')} успешно отправлено.")
            return True
        except requests.exceptions.RequestException as e:
            error_details = response.text if 'response' in locals() else str(e)
            logger.error(f"Ошибка отправки Telegram-оповещения для TX ID {alert.get('correlation_id')}: {error_details}")
            return False

    def _send_to_email(self, alert: Dict[str, Any]) -> bool:
        """
        Отправка оповещения по Email через SMTP.
        Автоматически выбирает SMTP_SSL для порта 465 или STARTTLS для других портов (например, 587).
        """
        config = self.email_config
        
        msg = EmailMessage()
        msg['Subject'] = f"🚨 FRAUD ALERT: TX ID {alert.get('correlation_id')} - Score {alert.get('risk_score')}"
        msg['From'] = config['sender_email']
        msg['To'] = config['recipient_email']
        
        body = f"""
        Фродовый алерт сработал. Полная информация об алерте и сработавших правилах:
        
        {json.dumps(alert, indent=2, default=str)}
        """
        msg.set_content(body)

        try:
            context = ssl.create_default_context()
            smtp_server = config['smtp_server']
            smtp_port = config['smtp_port']

            if smtp_port == 465:
                with smtplib.SMTP_SSL(smtp_server, smtp_port, context=context) as server:
                    server.login(config['sender_email'], config['password'])
                    server.send_message(msg)
            else:
                with smtplib.SMTP(smtp_server, smtp_port) as server:
                    server.starttls(context=context)
                    server.login(config['sender_email'], config['password'])
                    server.send_message(msg)
            
            logger.info(f"Email-оповещение для TX ID {alert.get('correlation_id')} успешно отправлено.")
            return True
        except Exception as e:
            logger.error(f"Ошибка отправки Email-оповещения для TX ID {alert.get('correlation_id')}: {e}", exc_info=True)
            return False

