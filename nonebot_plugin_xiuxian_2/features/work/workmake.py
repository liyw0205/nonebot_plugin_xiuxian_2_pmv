from .reward_data_source import reward
import random
from ...infrastructure.config.item_catalog import Items
from ...infrastructure.config.main import convert_rank, base_rank
from ..base.cultivation_rules import OtherSet
from datetime import datetime

def workmake(work_level, exp, user_level, random_source=None):
    random_source = random_source or random
    jsondata_ = reward()  # 实例化reward类
    if work_level == '江湖好手':
        work_level = '江湖好手'
    else:
        work_level = work_level[:3]  # 取境界前3位

    jsondata_ = reward()
    item_s = Items()
    yaocai_data = jsondata_.reward_yaocai_data()
    levelpricedata = jsondata_.reward_levelprice_data()
    ansha_data = jsondata_.reward_ansa_data()
    zuoyao_data = jsondata_.reward_zuoyao_data()
    
    work_json = {}
    work_list = [yaocai_data[work_level], ansha_data[work_level], zuoyao_data[work_level]]
    
    for w in work_list:
        work_info = random_source.choice(w)
        work_name = work_info['work_name']
        level_price_data = levelpricedata[work_level][work_info['level']]
        rate, isOut = countrate(exp, level_price_data["needexp"])
        
        success_msg = work_info['succeed']
        fail_msg = work_info['fail']
        
        item_type = get_random_item_type(random_source)
        if item_type in ["法器", "防具", "辅修功法"]:
            zx_rank = base_rank(user_level, 16)
        else:
            zx_rank = base_rank(user_level, 5)
        item_id = item_s.get_random_id_list_by_rank_and_item_type((zx_rank), item_type)
        if not item_id:
            item_id = 0
        else:
            item_id = random_source.choice(item_id)
        
        work_json[work_name] = [
            rate, 
            level_price_data["award"], 
            int(level_price_data["time"] * isOut), 
            item_id,
            success_msg,
            fail_msg
        ]
    
    return work_json

def get_random_item_type(random_source=None):
    random_source = random_source or random
    type_rate = {
        "功法": {"type_rate": 57},
        "神通": {"type_rate": 17},
        "药材": {"type_rate": 17},
        "辅修功法": {"type_rate": 1},
        "法器": {"type_rate": 4},
        "防具": {"type_rate": 4}
    }
    temp_dict = {}
    for i, v in type_rate.items():
        try:
            temp_dict[i] = v["type_rate"]
        except Exception:
            continue
    key = [OtherSet().calculated(temp_dict)]
    return key

def countrate(exp, needexp):
    rate = int(exp / needexp * 100)
    isOut = 1
    if rate >= 100:
        tp = 1
        flag = True
        while flag:
            r = exp / needexp * 100
            if r > 100:
                tp += 1
                exp /= 1.5
            else:
                flag = False

        rate = 100
        isOut = float(1 - tp * 0.05)
        if isOut < 0.5:
            isOut = 0.5
    return rate, round(isOut, 2)
