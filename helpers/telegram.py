import requests
import logging
from typing import List, Union
from datetime import datetime

class TelegramNotifier:
    def __init__(self, bot_token: str, chat_ids: Union[str, List[str]], message: str = None):
        self.bot_token = bot_token
        self.chat_ids = self._parse_chat_ids(chat_ids)        
        if message:
            self.send_message(message)
    
    def _parse_chat_ids(self, chat_ids: Union[str, List[str]]) -> List[str]:
        """Parse chat_ids dari string atau list"""
        if isinstance(chat_ids, str):
            return [chat_id.strip() for chat_id in chat_ids.split(",")]
        return chat_ids
    
    def send_message(self, message: str, html_format: bool = True) -> dict:
        """
        Send message ke multiple chat_ids
        Returns: {"success": int, "failed": int, "details": []}
        """
        url = f"https://api.telegram.org/bot{self.bot_token}/sendMessage"
        results = {"success": 0, "failed": 0, "details": []}
        for chat_id in self.chat_ids:
            try:
                payload = {
                    "chat_id": chat_id.strip(),
                    "text": message
                }
                
                # Enable markdown jika diminta
                if html_format:
                    payload["parse_mode"] = "HTML"
                
                response = requests.post(url, json=payload, timeout=10)
                
                if response.status_code == 200:
                    results["success"] += 1
                    logging.info(f"Message sent to {chat_id}")
                else:
                    results["failed"] += 1
                    results["details"].append(f"Failed {chat_id}: {response.status_code}")
                    logging.error(f"Failed to send to {chat_id}: {response.text}")
                    
            except Exception as e:
                results["failed"] += 1
                results["details"].append(f"Error {chat_id}: {str(e)}")
                logging.error(f"Exception for {chat_id}: {e}")
        
        return results

def send_telegram_notification(message: str, bot_token: str, chat_id:str, message_type: str = "info", dag:str = "dag_ingestion_mysq_bigquery"):
    """
    Send notification to Telegram with proper formatting
    
    Args:
        message: Message to send
        message_type: Type of message (info, success, warning, error)
    """
    icons = {
        "info": "ℹ️",
        "success": "✅", 
        "warning": "⚠️",
        "error": "❌",
        "start": "🚀",
        "progress": "⚡"
    }
    
    icon = icons.get(message_type, "📝")
    formatted_message = f"{icon} {message}\n\n🏷️ DAG: {dag}\n📅 Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
    
    TelegramNotifier(
        bot_token=bot_token,
        chat_ids=chat_id,
        message=formatted_message
    )

