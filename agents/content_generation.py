"""
多Agent协同运营自动化系统 - 内容生成Agent
"""
import asyncio
import logging
import random
from datetime import datetime
from typing import Any, Dict, List
from ..agent_base import AgentBase, Task, TaskResult

logger = logging.getLogger(__name__)


class ContentGenerationAgent(AgentBase):
    """内容生成Agent - 负责生成营销内容、文章、文案"""
    
    def __init__(self, message_queue=None):
        super().__init__(
            agent_type="content_generation",
            name="内容生成Agent",
            description="负责生成营销内容、文章、文案",
            max_workers=2,
            timeout=180,
            message_queue=message_queue
        )
        
        # 内容模板
        self.templates = {
            "product_announcement": self._product_announcement_template,
            "promotion": self._promotion_template,
            "social_post": self._social_post_template,
            "article": self._article_template,
            "email": self._email_template,
            "advertisement": self._advertisement_template
        }
        
        # 关键词库
        self.keywords = {
            "product": ["新品", "爆款", "热销", "推荐", "精选", "优质", "限时"],
            "promotion": ["优惠", "折扣", "活动", "特价", "满减", "赠品", "惊喜"],
            "urgency": ["立即", "马上", "最后", "限量", "抢购", "倒计时"],
            "quality": ["品质", "保证", "正品", "优质", "放心", "安心"]
        }
    
    async def process_task(self, task: Task) -> TaskResult:
        """
        处理内容生成任务
        """
        content_type = task.payload.get("type", "general")
        params = task.payload.get("params", {})
        
        logger.info(f"内容生成任务类型: {content_type}")
        
        try:
            if content_type in self.templates:
                result = await self.templates[content_type](params)
            else:
                result = await self._general_content(params)
            
            return TaskResult(
                task_id=task.id,
                success=True,
                data=result,
                metadata={"content_type": content_type}
            )
            
        except Exception as e:
            logger.error(f"内容生成失败: {str(e)}")
            return TaskResult(
                task_id=task.id,
                success=False,
                error=str(e)
            )
    
    async def _product_announcement_template(self, params: Dict) -> Dict[str, Any]:
        """产品公告模板"""
        await asyncio.sleep(0.5)
        
        product_name = params.get("product_name", "新产品")
        product_features = params.get("features", ["高品质", "高性能", "超划算"])
        target_audience = params.get("audience", "广大用户")
        
        # 生成标题
        title = f"【新品上市】{product_name}，{random.choice(self.keywords['product'])}来袭！"
        
        # 生成正文
        content = f"""🎉 惊喜发布！{product_name} 全新上市！

📦 产品介绍：
{chr(10).join(f"• {feature}" for feature in product_features)}

✨ 亮点特色：
• 采用最新技术，品质卓越
• 外观精美，设计时尚
• 操作简便，使用便捷

🎯 适用人群：{target_audience}

💰 首发优惠：现在购买享受8折优惠！

数量有限，先到先得！快来体验吧！"""

        # 生成社交媒体版本
        social_content = f"【新品上市】{product_name}来了！{random.choice(self.keywords['product'])}好物等你来~ #新品# #好物推荐#"
        
        return {
            "type": "product_announcement",
            "title": title,
            "content": content,
            "social_content": social_content,
            "hashtags": ["新品上市", "好物推荐", product_name],
            "timestamp": datetime.now().isoformat()
        }
    
    async def _promotion_template(self, params: Dict) -> Dict[str, Any]:
        """促销模板"""
        await asyncio.sleep(0.4)
        
        promotion_name = params.get("name", "限时优惠")
        discount = params.get("discount", "8折")
        products = params.get("products", ["热门商品"])
        duration = params.get("duration", "3天")
        
        # 生成标题
        title = f"【{promotion_name}】全场{discount}，错过等一年！"
        
        # 生成正文
        product_list = "\n".join([f"• {p}" for p in products])
        
        content = f"""🔥 {promotion_name}火热进行中！

⏰活动时间：{duration}

🎁 优惠内容：
{product_list}

💥 折扣力度：{discount}
✅ 品质保证
✅ 7天无理由退换
✅ 顺丰包邮

{random.choice(self.keywords['urgency'])} 抢购，库存有限！
扫码下方二维码立即参与！

""".strip()
        
        # 生成广告文案
        ad_copy = f"重磅福利！{promotion_name}开启，全场{discount}！{random.choice(self.keywords['urgency'])}行动，错过不再有！"
        
        return {
            "type": "promotion",
            "title": title,
            "content": content,
            "ad_copy": ad_copy,
            "duration": duration,
            "discount": discount,
            "cta": "立即抢购",
            "timestamp": datetime.now().isoformat()
        }
    
    async def _social_post_template(self, params: Dict) -> Dict[str, Any]:
        """社交媒体帖子模板"""
        await asyncio.sleep(0.3)
        
        platform = params.get("platform", "wechat")  # wechat, weibo, douyin
        topic = params.get("topic", "日常分享")
        tone = params.get("tone", "friendly")  # friendly, professional, humorous
        
        # 根据平台调整内容长度和风格
        if platform == "wechat":
            max_length = 200
        elif platform == "weibo":
            max_length = 140
        else:  # douyin
            max_length = 100
        
        # 生成内容
        templates = {
            "friendly": [
                "今天天气真好呀~ 分享一款超好用的产品给大家！✨ {product} #生活# #好物分享#",
                "小伙伴们，我又来种草啦！🌱 这款{product}简直太棒了，推荐推荐！ #推荐#",
            ],
            "professional": [
                "【专业推荐】{product}，品质保证，值得信赖。详情请咨询 #行业资讯#",
                "今日分享：{product}，专业品质，值得拥有。 #产品推荐#",
            ],
            "humorous": [
                "笑死了，这款{product}也太好用了吧！😂 强烈安利！ #搞笑# #好物#",
                "我的天！{product}也太香了吧！不允许你们不知道！ #必看# #种草#",
            ]
        }
        
        template = random.choice(templates.get(tone, templates["friendly"]))
        product = params.get("product", "宝藏产品")
        content = template.format(product=product)
        
        # 限制长度
        if len(content) > max_length:
            content = content[:max_length-3] + "..."
        
        # 生成配图建议
        image_suggestions = [
            "产品实物图",
            "使用场景图",
            "对比图",
            "用户评价截图"
        ]
        
        return {
            "type": "social_post",
            "platform": platform,
            "topic": topic,
            "tone": tone,
            "content": content,
            "image_suggestions": image_suggestions,
            "hashtags": self._generate_hashtags(topic),
            "best_post_time": self._get_best_post_time(platform),
            "timestamp": datetime.now().isoformat()
        }
    
    async def _article_template(self, params: Dict) -> Dict[str, Any]:
        """文章模板"""
        await asyncio.sleep(0.6)
        
        article_type = params.get("article_type", "product_review")
        title = params.get("title", "深度测评")
        keywords = params.get("keywords", ["产品", "测评"])
        
        if article_type == "product_review":
            content = self._generate_product_review(params)
        elif article_type == "guide":
            content = self._generate_guide(params)
        elif article_type == "news":
            content = self._generate_news(params)
        else:
            content = self._generate_general_article(params)
        
        return {
            "type": "article",
            "article_type": article_type,
            "title": title,
            "content": content,
            "summary": content[:200] + "...",
            "keywords": keywords,
            "reading_time": f"{len(content) // 500}分钟",
            "timestamp": datetime.now().isoformat()
        }
    
    async def _email_template(self, params: Dict) -> Dict[str, Any]:
        """邮件模板"""
        await asyncio.sleep(0.4)
        
        email_type = params.get("email_type", "newsletter")
        recipient = params.get("recipient", "尊敬的客户")
        
        if email_type == "newsletter":
            subject = "【Newsletter】本月精选内容已送达"
            content = self._generate_newsletter(params)
        elif email_type == "promotion":
            subject = f"【限时优惠】{params.get('promotion_name', '专属福利')}等你来！"
            content = self._generate_promotion_email(params)
        elif email_type == "welcome":
            subject = "欢迎加入我们的大家庭！"
            content = self._generate_welcome_email(params)
        else:
            subject = "来自我们的消息"
            content = "感谢您的关注！"
        
        return {
            "type": "email",
            "email_type": email_type,
            "subject": subject,
            "content": content,
            "recipient": recipient,
            "timestamp": datetime.now().isoformat()
        }
    
    async def _advertisement_template(self, params: Dict) -> Dict[str, Any]:
        """广告模板"""
        await asyncio.sleep(0.5)
        
        ad_type = params.get("ad_type", "banner")
        product = params.get("product", "产品")
        
        if ad_type == "banner":
            title = f"{product}，你值得拥有！"
            description = "立即点击，了解更多详情"
        elif ad_type == "video":
            title = f"{product}宣传视频"
            description = "30秒了解产品精髓"
        elif ad_type == "search":
            title = f"{product} - 品质之选"
            description = "官方正品保障"
        else:
            title = product
            description = "了解更多"
        
        # 生成多个版本
        versions = []
        for i in range(3):
            versions.append({
                "version": f"版本{i+1}",
                "title": f"{title} {random.choice(self.keywords['product'])}",
                "description": f"{description} {random.choice(self.keywords['urgency'])}",
                "cta": random.choice(["立即购买", "了解更多", "免费试用", "立即注册"])
            })
        
        return {
            "type": "advertisement",
            "ad_type": ad_type,
            "product": product,
            "versions": versions,
            "target_audience": params.get("audience", "广大用户"),
            "timestamp": datetime.now().isoformat()
        }
    
    async def _general_content(self, params: Dict) -> Dict[str, Any]:
        """通用内容生成"""
        await asyncio.sleep(0.3)
        
        topic = params.get("topic", "通用主题")
        
        return {
            "type": "general",
            "topic": topic,
            "content": f"关于{topic}的精彩内容正在准备中...",
            "timestamp": datetime.now().isoformat()
        }
    
    # 辅助方法
    def _generate_hashtags(self, topic: str) -> List[str]:
        """生成标签"""
        base_tags = ["#分享", "#推荐", "#种草"]
        topic_tags = [f"#{topic}"]
        return base_tags + topic_tags
    
    def _get_best_post_time(self, platform: str) -> str:
        """获取最佳发布时间"""
        times = {
            "wechat": "工作日 12:00-13:00 或 20:00-22:00",
            "weibo": "工作日 12:00-13:00 或 18:00-20:00",
            "douyin": "周末 18:00-21:00"
        }
        return times.get(platform, "随时")
    
    def _generate_product_review(self, params: Dict) -> str:
        """生成产品评测"""
        product = params.get("product", "本产品")
        
        return f"""# {product}深度评测报告

## 前言
今天给大家带来的是{product}的详细评测。作为一款备受关注的产品，它究竟表现如何？让我们一起来看看。

## 外观设计
首先来看外观，{product}采用了简约时尚的设计风格，整体线条流畅，手感舒适。

## 功能体验
在使用过程中，我们发现{product}的以下几个功能特别出色：
1. 操作简便，上手即用
2. 性能稳定，响应迅速
3. 性价比高，物超所值

## 优缺点总结
### 优点：
• 设计精美
• 功能丰富
• 性价比高

### 缺点：
• 暂无明显不足

## 结论
综合来看，{product}是一款值得推荐的产品。无论是自用还是送礼，都是不错的选择。

---
以上仅为个人观点，仅供参考。"""


    def _generate_guide(self, params: Dict) -> str:
        """生成指南"""
        topic = params.get("topic", "本话题")
        
        return f"""# {topic}完全指南

## 什么是{topic}？
{topic}是一个非常重要的话题，了解它可以帮助我们更好地...

## 为什么要关注{topic}？
1. 提升认知
2. 掌握技能
3. 获得优势

## 如何开始？
### 第一步：了解基础
首先，我们需要对{topic}有一个基本的认识。

### 第二步：实践应用
理论联系实际，通过实际操作来加深理解。

### 第三步：持续学习
保持学习的态度，不断更新知识。

## 常见问题
Q: {topic}难不难？
A: 只要用心学习，都不是问题。

## 总结
{topic}是一个值得深入了解的领域，希望本指南对大家有所帮助。"""


    def _generate_news(self, params: Dict) -> str:
        """生成新闻稿"""
        event = params.get("event", "重要事件")
        
        return f"""# {event}新闻稿

## 事件概述
近日，{event}引起了广泛关注...

## 详细报道
据相关人士透露，此次事件...

## 专家观点
业内专家表示，...

## 后续发展
我们将持续关注此事，并及时为大家带来最新报道。

## 相关链接
更多信息请访问我们的官方网站。"""


    def _generate_general_article(self, params: Dict) -> str:
        """生成通用文章"""
        topic = params.get("topic", "主题")
        
        return f"""# {topic}

## 概述
{topic}是一个值得关注的话题...

## 详细内容
本文将详细介绍{topic}的各个方面...

## 结论
希望通过本文，能够帮助大家更好地理解{topic}。"""


    def _generate_newsletter(self, params: Dict) -> str:
        """生成新闻简报"""
        return """尊敬的客户：

您好！感谢您一直以来的支持与信任。

本期 Newsletter 将为您带来以下精彩内容：

【本月动态】
• 新品上市通知
• 优惠活动预告
• 产品更新说明

【热门推荐】
• 本月热销产品
• 用户好评精选

【使用技巧】
• 产品使用小贴士
• 常见问题解答

【互动活动】
• 会员专享活动
• 社区交流机会

如有任何问题，欢迎随时联系我们。

祝好！

---
您的忠实伙伴
"""


    def _generate_promotion_email(self, params: Dict) -> str:
        """生成促销邮件"""
        promotion = params.get("promotion_name", "优惠活动")
        
        return f"""尊敬的客户：

您好！我们为您准备了特别的惊喜！

🎁 {promotion}

活动时间有限，错过等一年！

立即点击下方按钮参与：
[立即参与]

如有任何疑问，请联系我们的客服。

祝您购物愉快！

---
"""


    def _generate_welcome_email(self, params: Dict) -> str:
        """生成欢迎邮件"""
        return """尊敬的会员：

您好！欢迎加入我们的大家庭！🎉

感谢您选择我们，我们承诺为您提供优质的产品和服务。

【新会员专享】
• 首单优惠
• 专属客服
• 积分奖励

【如何使用】
1. 浏览商品
2. 加入购物车
3. 完成支付

如有任何问题，请联系我们的客服。

祝您购物愉快！

---
"""