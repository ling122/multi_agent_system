"""
多Agent协同运营自动化系统 - 客服Agent
"""
import asyncio
import logging
import random
from datetime import datetime
from typing import Any, Dict, List, Optional
from ..agent_base import AgentBase, Task, TaskResult

logger = logging.getLogger(__name__)


class CustomerServiceAgent(AgentBase):
    """客服Agent - 处理用户咨询和常见问题"""
    
    def __init__(self, message_queue=None):
        super().__init__(
            agent_type="customer_service",
            name="客服Agent",
            description="处理用户咨询和常见问题",
            max_workers=5,
            timeout=60,
            message_queue=message_queue
        )
        
        # 常见问题知识库
        self.knowledge_base = {
            "order": self._order_faq,
            "product": self._product_faq,
            "payment": self._payment_faq,
            "shipping": self._shipping_faq,
            "return": self._return_faq,
            "account": self._account_faq
        }
        
        # 情感分析关键词
        self.sentiment_keywords = {
            "positive": ["谢谢", "满意", "好", "棒", "喜欢", "感谢", "赞"],
            "negative": ["差", "烂", "垃圾", "不满", "退款", "投诉", "怒"],
            "urgent": ["急", "马上", "立即", "立刻", "超时", "很急"]
        }
    
    async def process_task(self, task: Task) -> TaskResult:
        """
        处理客服任务
        """
        task_type = task.payload.get("type", "inquiry")
        params = task.payload.get("params", {})
        
        logger.info(f"客服任务类型: {task_type}")
        
        try:
            if task_type == "inquiry":
                result = await self._handle_inquiry(params)
            elif task_type == "complaint":
                result = await self._handle_complaint(params)
            elif task_type == "feedback":
                result = await self._handle_feedback(params)
            elif task_type == "chat":
                result = await self._handle_chat(params)
            elif task_type == "sentiment_analysis":
                result = await self._analyze_sentiment(params)
            elif task_type == "auto_reply":
                result = await self._generate_auto_reply(params)
            else:
                result = await self._general_response(params)
            
            return TaskResult(
                task_id=task.id,
                success=True,
                data=result,
                metadata={"task_type": task_type}
            )
            
        except Exception as e:
            logger.error(f"客服处理失败: {str(e)}")
            return TaskResult(
                task_id=task.id,
                success=False,
                error=str(e)
            )
    
    async def _handle_inquiry(self, params: Dict) -> Dict[str, Any]:
        """处理咨询"""
        await asyncio.sleep(0.3)
        
        category = params.get("category", "general")
        question = params.get("question", "")
        
        # 查找知识库
        if category in self.knowledge_base:
            answer = random.choice(self.knowledge_base[category])
        else:
            answer = "感谢您的咨询。请详细描述您的问题，我们将尽快为您解答。"
        
        # 情感分析
        sentiment = self._detect_sentiment(question)
        
        return {
            "type": "inquiry",
            "category": category,
            "question": question,
            "answer": answer,
            "sentiment": sentiment,
            "suggested_actions": self._get_suggested_actions(category),
            "escalate": sentiment["label"] == "negative" and sentiment["score"] > 0.7,
            "timestamp": datetime.now().isoformat()
        }
    
    async def _handle_complaint(self, params: Dict) -> Dict[str, Any]:
        """处理投诉"""
        await asyncio.sleep(0.4)
        
        complaint_type = params.get("complaint_type", "general")
        description = params.get("description", "")
        user_id = params.get("user_id", "")
        
        # 情感分析
        sentiment = self._detect_sentiment(description)
        
        # 生成回复
        responses = {
            "product": "非常抱歉给您带来不便！关于产品问题，我们一定会认真处理并给您一个满意的答复。",
            "service": "我们对服务不周深感抱歉！您的反馈对我们非常重要，我们会立即改进。",
            "delivery": "抱歉给您带来困扰！关于配送问题，我们会第一时间联系相关部门处理。",
            "quality": "非常抱歉！产品质量问题我们高度重视，会立即为您解决。",
            "general": "感谢您的反馈，我们会尽快处理您的问题。"
        }
        
        response = responses.get(complaint_type, responses["general"])
        
        # 判断是否需要升级
        escalate = (
            sentiment["label"] == "negative" and sentiment["score"] > 0.8 or
            "投诉" in description or
            "退款" in description
        )
        
        return {
            "type": "complaint",
            "complaint_type": complaint_type,
            "description": description,
            "user_id": user_id,
            "response": response,
            "sentiment": sentiment,
            "ticket_id": f"TKT{random.randint(10000, 99999)}",
            "escalate": escalate,
            "priority": "high" if escalate else "normal",
            "actions": ["记录反馈", "跟进处理", "回访用户"] if escalate else ["记录反馈", "跟进处理"],
            "timestamp": datetime.now().isoformat()
        }
    
    async def _handle_feedback(self, params: Dict) -> Dict[str, Any]:
        """处理反馈"""
        await asyncio.sleep(0.3)
        
        feedback_type = params.get("feedback_type", "suggestion")
        content = params.get("content", "")
        
        # 分类反馈
        if "建议" in content or "希望" in content:
            feedback_type = "suggestion"
        elif "投诉" in content or "不满" in content:
            feedback_type = "complaint"
        elif "表扬" in content or "感谢" in content:
            feedback_type = "praise"
        
        responses = {
            "suggestion": "感谢您的宝贵建议！我们会认真考虑并不断改进。",
            "complaint": "非常抱歉给您带来不好的体验，我们会立即处理并改进。",
            "praise": "感谢您的认可！您的支持是我们最大的动力！",
            "general": "感谢您的反馈，我们会认真对待。"
        }
        
        return {
            "type": "feedback",
            "feedback_type": feedback_type,
            "content": content,
            "response": responses.get(feedback_type, responses["general"]),
            "thank_you": True,
            "follow_up": feedback_type in ["suggestion", "complaint"],
            "timestamp": datetime.now().isoformat()
        }
    
    async def _handle_chat(self, params: Dict) -> Dict[str, Any]:
        """处理聊天"""
        await asyncio.sleep(0.2)
        
        message = params.get("message", "")
        user_id = params.get("user_id", "")
        context = params.get("context", {})
        
        # 情感分析
        sentiment = self._detect_sentiment(message)
        
        # 意图识别
        intent = self._recognize_intent(message)
        
        # 生成回复
        reply = self._generate_reply(message, intent, sentiment, context)
        
        return {
            "type": "chat",
            "user_id": user_id,
            "message": message,
            "reply": reply,
            "intent": intent,
            "sentiment": sentiment,
            "suggested_questions": self._get_suggested_questions(intent),
            "timestamp": datetime.now().isoformat()
        }
    
    async def _analyze_sentiment(self, params: Dict) -> Dict[str, Any]:
        """情感分析"""
        await asyncio.sleep(0.2)
        
        text = params.get("text", "")
        sentiment = self._detect_sentiment(text)
        
        return {
            "type": "sentiment_analysis",
            "text": text,
            "sentiment": sentiment,
            "suggested_action": "升级处理" if sentiment["label"] == "negative" and sentiment["score"] > 0.7 else "正常处理",
            "timestamp": datetime.now().isoformat()
        }
    
    async def _generate_auto_reply(self, params: Dict) -> Dict[str, Any]:
        """生成自动回复"""
        await asyncio.sleep(0.2)
        
        question = params.get("question", "")
        category = params.get("category", "general")
        
        # 关键词匹配
        keywords = {
            "物流": ["配送", "快递", "物流", "发货", "到货"],
            "售后": ["退货", "换货", "退款", "维修", "质保"],
            "产品": ["规格", "功能", "用法", "材质", "尺寸"],
            "订单": ["下单", "支付", "取消", "修改", "状态"],
            "账户": ["注册", "登录", "密码", "会员", "积分"]
        }
        
        # 匹配分类
        matched_category = category
        for cat, words in keywords.items():
            if any(w in question for w in words):
                matched_category = cat
                break
        
        # 生成回复
        auto_replies = {
            "物流": "您好！关于物流问题，您可以点击'我的订单'查看物流信息。如有特殊情况，请联系客服。",
            "售后": "您好！我们的售后政策是7天无理由退换货，质量问题包退包换。请联系客服处理。",
            "产品": "您好！关于产品详情，请查看商品页面描述。如有疑问，欢迎咨询。",
            "订单": "您好！您可以在'我的订单'中查看订单状态。如需修改订单，请联系客服。",
            "账户": "您好！请在登录页面点击'忘记密码'进行重置。如有其他问题，请联系客服。",
            "general": "您好！感谢您的咨询。请描述您的问题，我会尽力帮助您。"
        }
        
        reply = auto_replies.get(matched_category, auto_replies["general"])
        
        return {
            "type": "auto_reply",
            "question": question,
            "category": matched_category,
            "reply": reply,
            "confidence": 0.85,
            "timestamp": datetime.now().isoformat()
        }
    
    async def _general_response(self, params: Dict) -> Dict[str, Any]:
        """通用响应"""
        await asyncio.sleep(0.2)
        
        return {
            "type": "general",
            "message": "您好！请问有什么可以帮助您的？",
            "suggested_options": [
                "查询订单",
                "了解产品",
                "售后服务",
                "投诉建议"
            ],
            "timestamp": datetime.now().isoformat()
        }
    
    # 辅助方法
    def _detect_sentiment(self, text: str) -> Dict[str, Any]:
        """情感检测"""
        positive_count = sum(1 for w in self.sentiment_keywords["positive"] if w in text)
        negative_count = sum(1 for w in self.sentiment_keywords["negative"] if w in text)
        urgent_count = sum(1 for w in self.sentiment_keywords["urgent"] if w in text)
        
        total = positive_count + negative_count + 1
        
        if negative_count > positive_count:
            label = "negative"
            score = min(negative_count / total, 1.0)
        elif positive_count > negative_count:
            label = "positive"
            score = min(positive_count / total, 1.0)
        else:
            label = "neutral"
            score = 0.5
        
        # 紧急程度
        urgency = "high" if urgent_count > 0 else "normal"
        
        return {
            "label": label,
            "score": round(score, 2),
            "urgency": urgency,
            "positive_count": positive_count,
            "negative_count": negative_count
        }
    
    def _recognize_intent(self, text: str) -> Dict[str, Any]:
        """意图识别"""
        intents = {
            "query": ["查询", "看看", "有没有", "可以", "怎么"],
            "order": ["下单", "购买", "买", "订单", "支付"],
            "cancel": ["取消", "不要了", "退货", "退款"],
            "complaint": ["投诉", "不满", "差", "烂", "垃圾"],
            "thanks": ["谢谢", "感谢", "好", "棒"]
        }
        
        matched_intent = "general"
        confidence = 0.5
        
        for intent, keywords in intents.items():
            if any(kw in text for kw in keywords):
                matched_intent = intent
                confidence = 0.8
                break
        
        return {
            "intent": matched_intent,
            "confidence": confidence
        }
    
    def _generate_reply(
        self,
        message: str,
        intent: Dict,
        sentiment: Dict,
        context: Dict
    ) -> str:
        """生成回复"""
        intent_type = intent.get("intent", "general")
        
        replies = {
            "query": "好的，我来帮您查询。请稍等...",
            "order": "好的，您想购买什么商品呢？我可以为您推荐。",
            "cancel": "我理解您要取消订单。请问是什么原因呢？",
            "complaint": "非常抱歉给您带来不便！请您详细说明问题，我们会立即处理。",
            "thanks": "不客气！很高兴能帮到您！",
            "general": "您好！请问有什么可以帮到您？"
        }
        
        return replies.get(intent_type, replies["general"])
    
    def _get_suggested_questions(self, intent: Dict) -> List[str]:
        """获取建议问题"""
        intent_type = intent.get("intent", "general")
        
        suggestions = {
            "query": ["如何查询订单物流？", "产品有哪些规格？", "有什么优惠活动？"],
            "order": ["如何下单？", "支持哪些支付方式？", "什么时候发货？"],
            "cancel": ["如何取消订单？", "取消后多久退款？", "可以退货吗？"],
            "complaint": ["如何申请售后？", "质量问题如何处理？", "如何投诉？"],
            "thanks": ["还有其他问题吗？", "需要其他帮助吗？"],
            "general": ["查询订单", "了解产品", "售后服务", "投诉建议"]
        }
        
        return suggestions.get(intent_type, suggestions["general"])
    
    def _get_suggested_actions(self, category: str) -> List[str]:
        """获取建议操作"""
        actions = {
            "order": ["查看订单", "修改订单", "取消订单"],
            "product": ["查看详情", "加入购物车", "联系客服"],
            "payment": ["选择支付方式", "查看支付记录", "联系客服"],
            "shipping": ["查看物流", "修改地址", "联系快递"],
            "return": ["申请退货", "查看进度", "联系客服"],
            "account": ["修改资料", "绑定手机", "设置密码"]
        }
        
        return actions.get(category, ["联系客服", "查看帮助"])
    
    # FAQ数据
    @property
    def _order_faq(self) -> List[str]:
        return [
            "您可以在'我的订单'中查看所有订单状态。",
            "订单修改需要在发货前进行，请及时联系客服。",
            "订单取消后，退款将在1-3个工作日内原路返回。"
        ]
    
    @property
    def _product_faq(self) -> List[str]:
        return [
            "我们的产品都是正品，质量有保障。",
            "产品详情页有详细的规格参数介绍。",
            "不同产品有不同的保修期，具体请查看产品页面。"
        ]
    
    @property
    def _payment_faq(self) -> List[str]:
        return [
            "我们支持微信、支付宝、银行卡等多种支付方式。",
            "支付安全问题请放心，我们采用安全加密技术。",
            "发票可以随商品一起寄出，也可以申请电子发票。"
        ]
    
    @property
    def _shipping_faq(self) -> List[str]:
        return [
            "正常情况下，订单48小时内发货，快递2-5天送达。",
            "您可以在订单详情中查看物流信息。",
            "偏远地区可能会延迟送达，敬请谅解。"
        ]
    
    @property
    def _return_faq(self) -> List[str]:
        return [
            "7天内无理由退换货（不影响二次销售）。",
            "质量问题我们承担来回运费。",
            "退货流程：申请退货→填写物流单号→等待审核→退款完成。"
        ]
    
    @property
    def _account_faq(self) -> List[str]:
        return [
            "忘记密码可以在登录页面点击'忘记密码'重置。",
            "会员积分可以兑换优惠券或礼品。",
            "修改个人信息请进入'我的账户'设置。"
        ]