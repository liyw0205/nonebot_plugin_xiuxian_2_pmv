"""Read-only build choices, kept separate from combat and automatic policies."""

from dataclasses import dataclass

from .content import BUILDS, CONTENT_VERSION, EQUIPMENT, GRADES, IDENTITIES, ITEMS, SKILLS, SKILL_CODES, equipment_ids, item_ids, skill_ids, themes_for
from .descriptions import item_description, skill_description
from .screens import Screen, command
from .themes import ROUTE_THEMES, theme_name

SECTIONS = ("联动", "成长", "取舍", "PVP")


@dataclass(frozen=True)
class BuildGuide:
    core_skills: tuple[str, ...]
    core_equipment: tuple[str, ...]
    chains: tuple[str, ...]
    alternatives: tuple[tuple[str, str, str], ...]
    counters: str
    pvp_order: tuple[str, ...]
    pvp_note: str
    items: tuple[str, ...]
    upgrade_order: tuple[str, ...]
    identity_note: str


GUIDES = {
    "vr_build_venom": BuildGuide(
        ("S01", "S13"), ("corrosion_needle", "venom_pendant"),
        ("棘毒刺/毒沼加毒 → 首次身份多1层，腐蚀针命中多1层 → 至少4毒启动蚀骨坠；孢衣只在成功加层时给盾。",
         "毒爆消掉最早到期毒转即时伤害，L3起达标且敌存活可治疗；留长毒持续伤还是消层续命需取舍。",
         "清明下一回合真净化 → 攻击增益、守心佩盾、断惑镜回能；无负面没有收益，不是常驻输出。"),
        (("S21", "S20", "用回春换主动续命，失去延迟净化/守心/断惑链"),
         ("vr_eq_healer_ring", "vr_eq_guard_charm", "青囊强化毒爆有效技能治疗，不强化药；失去净化盾"),
         ("vr_eq_cinder_spore", "vr_eq_venom_pendant", "腐烬珠需另供火并真引爆，留槽学火；失去单系毒结算增伤")),
        "毒棘卫毒抗、净化、盾削毒HP伤；L5毒刺穿甲不绕毒抗。无针仍可用专属/毒沼供层。",
        ("S20", "S16", "S13", "S01"),
        "毒爆放前会有毒就爆，不自动等3层；毒沼放前则可能先补层。专属CD0放首项会挡住后续。",
        ("hp_50", "antidote", "energy_35"), ("S13", "S16", "S20", "S01"),
        "棘药客首次多毒最适配；其他身份若补S01须让出一额外槽，可舍毒沼，失去长毒与快速满层。"),
    "vr_build_ember": BuildGuide(
        ("S02", "S14"), ("fire_seed", "ash_coat"),
        ("燎火弹/焚风供火 → 有火后再次攻击才触发烬纹杖补火 → 引燃耗层，火种坠增引爆伤。",
         "真消火才触发灰烬衣/余烬环盾；身份首次少耗1，只有1火时首次引燃不真耗，不能虚发盾。",
         "回春有效治疗 → 青囊额外恢复；药不触发。供火、引爆、治疗均占行动，不是免费连招。"),
        (("S30", "S15", "灵流替焚风保能量，专属仍供火；失去焚风补层/虚弱"),
         ("S24", "S15", "净刃改为驱散反制，失去额外供火"),
         ("vr_eq_cinder_spore", "vr_eq_ember_ring", "另留槽取毒才可跨系引爆回能；失去消火/反伤盾")),
        "灰烬巨像50%火抗、净息清火、护盾；缺杖仍有专属供火，缺灰烬衣可用其他防具但不是同链。",
        ("S21", "S14", "S15", "S02"),
        "引燃前置有火就消，不会等满层；焚风优先则更常供火。专属首项可能永久压住引燃。",
        ("hp_50", "antidote", "energy_35"), ("S14", "S15", "S21", "S02"),
        "灰烬客首爆少耗可留火；其他身份可用焚风/引燃/回春三额外，不额外塞入燎火弹。"),
    "vr_build_mirror": BuildGuide(
        ("S09", "S25"), ("echo_blade", "twin_ring"),
        ("鹰眼强化下一攻击各段 → 双燕击两段各判迷/暴击/防御；第二段真扣HP才有回响追伤。",
         "双段命中回连珠1能；L3双燕附迟缓可给霜纹袍盾。暴击真扣HP才有锐羽追伤，共用追伤6。",
         "迷造成敌真落空 → 折光盾/身份首次回能；汲生按实际直伤治疗，盾全挡不吸血。"),
        (("S03", "S25", "霜钉主动迟缓换掉暴击准备，先手/霜回铃前置更稳定但仍须命中"),
         ("S27", "S26", "缚足换掉吸血，优先迟缓与霜弦弓/霜回铃；需另备续航"),
         ("vr_eq_frost_echo", "vr_eq_feather_pendant", "先迟缓再双命中且第二段扣血才追伤；本次L3新迟缓不算前置")),
        "高防逐段扣伤、盾挡追伤/汲生、迷让一段落空会失双命中；缺回响仍可连珠回能。",
        ("S25", "S26", "S09", "S04"),
        "鹰眼在前只在增益未挂时使用；汲生不检查缺血，会抢双击行动，可将S09提前。不是自动连招保证。",
        ("hp_35", "clear_eye", "energy_35"), ("S09", "S25", "S26", "S04"),
        "镜客用迷减压；霜行者可保持这三额外，以专属迟缓先供霜回链，失去迷落空被动。"),
    "vr_build_charge": BuildGuide(
        ("S06", "S17"), ("star_spear", "charge_robe"),
        ("战吼 → 下一回合崩星蓄 → 再下一行动释放，战吼3回合覆盖；释放按当前攻击，驱散后变弱。",
         "L3穿甲60%+断星枪20%至80%上限；蓄势袍起手8盾每战两次，L5技能盾共用自动盾12。",
         "释放命中 → 蓄光回能；本人受有效打断 → 定星每战首次回能，主动取消不给。反戈/清明各另占行动。"),
        (("S05", "S22", "叠垒替反戈保起手，失去技能反击"),
         ("S18", "S20", "铁衣替延迟净化，失去净化攻击/守心盾"),
         ("vr_eq_return_star", "vr_eq_star_ring", "蓄力起手给一次反击，与反戈取高；失去受打断回能补偿")),
        "雷刺/雷裁有效命中打断、硬控、迷、先手驱散破坏两行动投资；缺枪仍有技能基础穿甲。",
        ("S20", "S17", "S22", "S06"),
        "反戈在前会先花一行动，不保证三步战吼连招；蓄力中强制释放，受打断失本回合行动。",
        ("hp_50", "clear_eye", "focus"), ("S06", "S17", "S20", "S22"),
        "断星客首次释放增倍率；其他身份把S06作额外并舍S22，保持战吼/清明/蓄力三额外。"),
    "vr_build_reflect": BuildGuide(
        ("S31", "S22"), ("riposte_armor", "healer_ring"),
        ("荆甲按整次直接攻击实际HP损失反伤 → 存活追加盾/余烬盾；盾全挡没有这条反伤链。",
         "反戈与回锋甲取最高系数反击一次；盾全挡仍可因命中反击，与反伤共用每回合反应伤害20。",
         "回春有效治疗配青囊；堆防/盾提高存活也降低实损反伤。致命返伤可能相灭，PVE仍失败。"),
        (("S18", "S22", "铁衣替反戈减伤，失去技能反击且降低反伤基数"),
         ("vr_eq_guard_charm", "vr_eq_healer_ring", "守心仅提升生命上限，本套无清明不触发其盾；已有绳结不能重复佩戴"),
         ("vr_eq_return_star", "vr_eq_ember_ring", "仅新局留槽另学蓄力才提供反击姿态；失去消火/反伤盾")),
        "毒火/DOT/引爆不触发反应；有甲免额外反戈仍只0.5A反击，没甲仍可用荆甲与反戈。",
        ("S21", "S31", "S22", "S05"),
        "荆甲/反戈只在未挂时补；叠垒排最后减少先堆盾压反伤，但自动策略不以反伤为目标搜索。",
        ("hp_50", "antidote", "iron"), ("S21", "S31", "S22", "S05"),
        "磐甲客首次盾适合保命但会压反伤基数；其余身份保留三额外即可，专属不强加第四技能。"),
}
GUIDES.update({
    "vr_build_freeze": BuildGuide(
        ("S03", "S35", "S37"), ("ice_string", "stun_chime"),
        ("先霜钉供迟缓，下一行动霜锁在L3起积冰控；震脉积晕控共用破韧，不保证首领一击受控。",
         "旧迟缓+本次有效积韧/成控 → 寒潭弦追伤；实际成控才镇魄铃回能。霜纹袍加迟缓给盾。",
         "灵息有效治疗给回生盾，L3起净化；冰受后续直伤会碎，控住后用治疗或整理行动而非盲打。"),
        (("S10", "S35", "早期眩晕替霜锁，失去旧迟缓冰控与长窗口"),
         ("S21", "S48", "回春治疗毒火，失去灵息L5回能"),
         ("vr_eq_frost_bow", "vr_eq_ice_string", "迟缓直伤增幅替积韧追伤，无镇魄也可破韧控敌")),
        "免疫/定神阻断控制收益；首领破韧3、两回合未积韧会清零；速度逆转或迷让命中失败。没弦/铃仍能控制但不额外追伤/回能。",
        ("S48", "S35", "S37", "S03"), "固定优先序不自动等旧迟缓或留冰窗；治疗满血会跳过，冰可能被后续直伤打破。",
        ("hp_35", "cleanse", "swift"), ("S35", "S37", "S48", "S03"),
        "霜行者先手与专属供迟缓最省槽；其他身份舍震脉补S03，仍三额外，但少一套晕破韧。"),
    "vr_build_counter": BuildGuide(
        ("S42", "S38"), ("thunder_pike", "thunder_seed"),
        ("读已保存的敌蓄力意图，先手断势命中打断 → 引雷枪追伤、霆火种加火；取消自己的蓄力不是打断。",
         "断势符可在缺能或断势冷却时替代本次打断行动，无固有伤害；敌先释放则窗口失效且不消耗符。",
         "破阵双段命中给连珠回能；护心盾减伤保窗口，HP/能量药真恢复给补灵盾，药仍占行动。"),
        (("S29", "S42", "雷刺命中打断替断势，失去L3回能/L5积韧"),
         ("S18", "S43", "铁衣保直接减伤，无护心盾与净化"),
         ("vr_eq_plain_sword", "vr_eq_thunder_pike", "无枪仍能阻止释放，只失去成功打断追伤")),
        "不蓄力的敌人不给打断收益；敌更快、硬控或迷破坏技能窗口。断势符无命中检定但仍受行动次序；没有符就靠技能与防守。",
        ("S43", "S42", "S38", "S03"), "自动技能不会专等蓄力；断势符只在本人先手且敌已有蓄力时选择，急救/净化仍优先。",
        ("hp_35", "disrupt", "energy_35"), ("S42", "S38", "S43", "S03"),
        "霜行者先手适配；镜客可保同三额外，用迷争窗口，但首回合没有速度加成。"),
    "vr_build_hunt": BuildGuide(
        ("S50", "S38"), ("meteor_bow", "hunt_token"),
        ("星痕命中留本人标记 → 后续破阵双击直伤扣血才消印追伤/猎魂盾；本次留印伤害不兑现新印。",
         "陨星弓要求攻击前本人旧印、双命中且第二段扣血；霜回铃须攻击前旧迟缓，共用追伤6。",
         "星痕仪留印回能与连击技能回能共用1；灵息提供有效治疗，标记可被净化且到期，不叠多个印。"),
        (("S09", "S38", "双燕替破阵提供L3迟缓，失去穿甲与技能L3回能"),
         ("S40", "S48", "猎瞳换治疗准备暴击，必须改带生命药承担续航"),
         ("vr_eq_echo_blade", "vr_eq_meteor_bow", "回响不要求印但没有标记双击额外条件收益")),
        "敌盾全挡、迷少一命中、净化标记、速度或标记到期阻止兑现。缺弓/仪可继续星痕后普攻消印，少追伤/回能。",
        ("S48", "S50", "S38", "S04"), "星痕CD与固定序可能重复留印，不能保证每次都双击兑现；满盾不消印，不按目录自动借缺件。",
        ("hp_35", "clear_eye", "shield_sunder"), ("S50", "S38", "S48", "S04"),
        "镜客迷减压适配；霜行者同三额外可用专属迟缓供霜回，但不保留镜客迷被动。"),
    "vr_build_shield": BuildGuide(
        ("S05", "S39"), ("iron_fist", "shield_flow"),
        ("叠垒/护心供盾 → 垒锋在攻击前真实消自身盾增倍率 → 化盾环回能1；空盾不回能，不因被敌打破领奖。",
         "玄铁拳按攻击前有盾且直伤扣血追伤，耗尽自身盾也可触发；化盾环即使攻击落空仍按真实耗盾回能。",
         "耗盾降低防护，熔岩衣只认敌主动攻击耗尽原盾后的减伤；灵息/回生与战内药/补灵补盾都占行动。"),
        (("S18", "S43", "铁衣减伤替护心，失去供盾与净化"),
         ("vr_eq_plain_cord", "vr_eq_shield_flow", "绳结开场2盾替化盾环，失去耗盾回能但叠垒/垒锋仍可运作"),
         ("vr_eq_plain_sword", "vr_eq_iron_fist", "普通武器保垒锋耗盾增倍率，失去有盾直伤追伤")),
        "敌快速拆盾、持续伤害、驱散防御或迷会浪费耗盾投资；无化盾环也可用凝神/能量药，不许空盾无限回能。",
        ("S48", "S05", "S39", "S43"), "叠垒优先会占额外行动；自动序不是根据盾余额的最佳搜索，耗盾回能仍每回合1。",
        ("hp_35", "ward", "energy_35"), ("S39", "S05", "S48", "S43"),
        "磐甲客首次盾+5最适配；其他身份舍护心补S05，三额外为叠垒/垒锋/灵息。"),
    "vr_build_cleanse": BuildGuide(
        ("S46", "S33"), ("venom_fang", "clear_bead"),
        ("敌真实施加负面 → 解厄步立即净化并按种数治疗 → 清藤盾/清心回能/净锋追伤，自动链不递归。",
         "棘毒刺供毒 → 腐烬爆真耗毒追伤并L3转火；调和主动回能留减耗，不能用无负面解厄刷资源。",
         "盈灵瓶只认技能实际治疗且溢出；满血纯溢出不给回能，解厄L5/清心/盈灵共用回能1。"),
        (("S20", "S46", "清明延迟净化替立即解厄，失去即时按种数治疗"),
         ("S21", "S49", "回春替回能减耗，需另备能量药"),
         ("vr_eq_plain_cord", "vr_eq_purge_bell", "绳结保初盾，失去净化追伤；净化本身仍有效")),
        "不施负面的敌人没有净化收益；硬控时不能主动解厄，要等受控行动结束。高毒抗/净息清毒克制进攻链。",
        ("S46", "S49", "S33", "S01"), "无负面跳过解厄；自动回能不是免费净化循环，清明替代须额外等一个回合。",
        ("hp_35", "cleanse", "energy_35"), ("S33", "S46", "S49", "S01"),
        "棘药客省供毒槽；其余身份舍调和补毒沼，净化/耗毒/供毒三额外，不额外加专属毒刺。"),
    "vr_build_mixed": BuildGuide(
        ("S32", "S33", "S34"), ("venom_fang", "cinder_spore"),
        ("瘴雨L3起供毒火 → 腐烬爆真耗毒且转火 → 霜烬真耗火；腐烬珠要求耗一系后另一系仍留层才回能。",
         "双蚀棱只认攻击前旧毒火与主动直伤扣血；引爆/DOT不是直接攻击，须用专属直伤或普攻兑现。",
         "灰烬衣真耗火给盾；补灵印靠有限药恢复给盾。三个技能已占满额外槽，不能再塞治疗/净化技能。"),
        (("S13", "S32", "毒沼替瘴雨，火由专属供，失去一次行动双系供层"),
         ("S21", "S34", "回春替霜烬续航，保留专属供火，失去耗火控；异身份不可另塞引燃"),
         ("vr_eq_corrosion_needle", "vr_eq_venom_fang", "针供毒替耗毒追伤，资源链仍需真消层")),
        "双抗、净化、盾与先消空一系都会切回能链；首轮L1瘴雨只供毒，不能假称双系已成。缺珠仍能引爆，但要凝神/能量药。",
        ("S33", "S34", "S32", "S02"), "引爆优先有层就消，不会自动保留另一系或凑混合；药/凝神仍占行动，固定序可能断链。",
        ("hp_50", "antidote", "energy_35"), ("S32", "S33", "S34", "S02"),
        "灰烬客专属供火使L1可双系；其他身份到瘴雨L3才自行供火，早期舍霜烬换燎火弹仍三槽。"),
    "vr_build_execute": BuildGuide(
        ("S08", "S07"), ("plain_sword", "city_armor"),
        ("穿甲矢降低直接伤害的防御成本，L5附降防 → 断空斩L5只在攻击前敌生命≤30%时增加倍率，不是直接处决。",
         "裂盾砂花一行动最多拆12敌盾，不扣HP、不消印/触发反应；面对高盾要比较拆盾和直接穿甲的行动收益。",
         "灵息治疗/回生盾、战内药/补灵盾保低血收尾；锐羽仅暴击真扣血追伤，不承诺暴击。"),
        (("S38", "S08", "破阵双击穿甲替穿甲矢，失去L5降防且每段独立扣防"),
         ("S24", "S48", "净刃替治疗应对敌增益，必须用生命药续航"),
         ("vr_eq_plain_cord", "vr_eq_feather_pendant", "绳结替暴击追伤保初盾，低血技能增幅仍有效")),
        "生命比例在出手前判定，敌先治疗可脱离阈值；盾吸直伤、迷落空、低速和反应伤害威胁收尾。缺砂靠持续打盾，缺暴击件仍能斩杀增倍率。",
        ("S48", "S08", "S07", "S03"), "自动固定序不按30%阈值搜索最佳斩杀；裂盾砂仅敌盾至少6时选择，不当固有伤害道具。",
        ("hp_35", "shield_sunder", "clear_eye"), ("S07", "S08", "S48", "S03"),
        "霜行者先手便于控制低血窗口；镜客可保同三额外用迷减压，专属不强行加入穿甲套。"),
})
GROWTH_CHOICES = {
    "vr_build_venom": (
        "L1：专属/毒沼供毒，毒爆抢即时伤，清明只在有负面时有价值。",
        "L2：优先延长毒沼到4跳，或提升毒爆每层伤；长留毒与提前消层互有代价。",
        "L3：专属3层/毒沼4层更快达蚀骨阈值；毒爆实际消至少2且敌存活治疗4，清明可清3种。",
        "L4：毒沼5跳更值得留层，毒爆每层7抢伤；不能同时保留已消费层继续跳毒。",
        "L5：毒刺4层条件穿甲只加直伤；毒沼盾4、毒爆治疗6、净化盾4均需真触发，择续航或清理。"),
    "vr_build_ember": (
        "L1：专属供火、引燃消费、回春续战；首爆少耗1并不等于永久免费盾。",
        "L2：供火直伤/引燃每层伤/回春治疗提升，币不足时先选当前缺伤还是缺生命。",
        "L3：专属3火/焚风4火与引燃最多5层联动；回春可清一种毒火，兼顾敌方DOT。",
        "L4：更强直伤/引燃每层6与治疗30，保火给杖还是清空抢伤仍需选择。",
        "L5：焚风附虚弱，专属对燃烧目标增伤；引燃真耗至少3才技能盾4，回春清两种。"),
    "vr_build_mirror": (
        "L1：鹰眼准备各段暴击，双击命中才连珠回能；迷与盾能切断第二段扣血追伤。",
        "L2：双段系数/鹰眼暴击/汲生直伤提升，但仍两次扣防。",
        "L3：双燕双命中迟缓2给霜纹盾，并为下一次霜回铃准备；鹰眼穿甲10%，汲生上限15。",
        "L4：更强直伤与迷后虚弱；有盾时加强汲生也不会免费回复。",
        "L5：双燕迟缓3、鹰眼穿甲20%及45%暴击增幅（总50%）、汲生60%上限18；占行动与命中条件不消失。"),
    "vr_build_charge": (
        "L1：战吼3回合覆盖蓄力释放；反戈预挂/清明净化会另占准备行动。",
        "L2：蓄力系数3.4、战吼攻击30%、反戈系数1.0，选爆发还是反应投入。",
        "L3：蓄力穿甲60%配枪至80%，战吼速度+2；反戈反击后盾4，清明可清3种。",
        "L4：释放系数3.8/战吼35%/反戈1.2；被打断仍失两行动投资，不因级高保证出手。",
        "L5：蓄力起手盾6与袍8共用自动盾12；战吼速度+3、反戈盾6、清明成功盾4，按敌意图选强化。"),
    "vr_build_reflect": (
        "L1：荆甲按实损20%反伤，上限10；反戈0.8与甲0.5取高，先盾会降低反伤基数。",
        "L2：荆甲25%、反戈1.0、回春25；资源有限时按持续实损与生命缺口选升。",
        "L3：存活反伤后盾3、反击后盾4、叠垒防御+2；回春清一类毒火，DOT不触发反应。",
        "L4：荆甲35%、反戈1.2、回春30，取伤换反伤不可误当无损循环。",
        "L5：荆甲反伤上限12/后盾5、反戈后盾6、叠垒防御+4、回春清两类；反应共用20，自动盾共用12。"),
}
GROWTH_CHOICES.update({
    "vr_build_freeze": (
        "L1：霜钉先供迟缓，震脉积晕；霜锁还不能把旧迟缓转冰，治疗另占行动。",
        "L2：霜锁迟缓延到3回合，震脉直伤提高；不改变破韧阈值。",
        "L3：霜锁旧迟缓积冰、震脉积韧追伤、灵息清一种负面；首领仍需3破韧。",
        "L4：霜锁迟缓-4，震脉穿甲20%，灵息治疗22；冰不因升阶免于直伤破碎。",
        "L5：霜锁遇免控给盾，震脉可打断，灵息有效治疗回能1；共享自动盾12/回能1。"),
    "vr_build_counter": (
        "L1：断势命中已蓄力敌人才打断，破阵两段穿甲10%，护心供盾；符可替一次断招。",
        "L2：断势倍率1.2、破阵每段0.75、护心盾20；先后手窗口不变。",
        "L3：成功打断回能1，破阵双命中回能1共用预算，护心清迟缓。",
        "L4：断势倍率1.5、破阵穿甲30%、护心减伤15%；迷仍能让技能落空。",
        "L5：成功打断再积晕控，破阵双命中迟缓，护心清虚弱；符不复制技能阶段附效。"),
    "vr_build_hunt": (
        "L1：星痕留印追伤2，后续双击或普攻扣HP消印；装备只认攻击前旧印。",
        "L2：星痕直伤1.1、破阵两段0.75、灵息治疗18，按生存与兑现选择。",
        "L3：印追伤3，破阵双命中回能，灵息清一种；星痕仪与技能共用回能1。",
        "L4：印延至4回合、破阵穿甲30%、灵息治疗22；净化与全挡仍克制印。",
        "L5：消印回能、破阵迟缓供下一次霜回、灵息有效治疗回能；不超过回能1/追伤6。"),
    "vr_build_shield": (
        "L1：叠垒供盾，垒锋最多耗8盾增倍率；化盾环真耗盾回能，不因空盾触发。",
        "L2：垒锋最多耗12盾，护心盾20，灵息治疗18；消更多盾也只回能1。",
        "L3：垒锋穿甲20%，叠垒加防2，护心清迟缓，灵息净化一种。",
        "L4：垒锋基础1.3、护心减伤15%、灵息治疗22；耗盾与保防仍需取舍。",
        "L5：真实耗盾后垒锋加防3，叠垒防4，护心清虚弱，灵息回能；共享资源预算不变。"),
    "vr_build_cleanse": (
        "L1：解厄净一种按种治疗4，腐烬爆耗毒，调和回能3；无负面不能主动解厄。",
        "L2：解厄清两种、腐烬爆最多耗4层、调和回能4，先看敌是否供负面。",
        "L3：解厄成功盾4，腐烬爆耗毒最多转2火，调和净一种；不重复递归净化。",
        "L4：解厄清三种、腐烬爆每层5、调和减耗延2回合；清几种与治疗实量有别。",
        "L5：解厄回能1，耗毒附虚弱，调和盾6；清心/盈灵与技能回能共用1。"),
    "vr_build_mixed": (
        "L1：瘴雨只供毒，火靠灰烬专属；腐烬爆耗毒、霜烬耗火，不能一边清空一边保层。",
        "L2：瘴雨毒延4跳，腐烬爆耗4、霜烬每层5；能量药与凝神需行动。",
        "L3：瘴雨同时供火，腐烬爆转火最多2，霜烬耗火迟缓；腐烬珠只认另一系仍存。",
        "L4：瘴雨供更多毒层，腐烬爆每层5、霜烬最多耗4；双蚀棱只认后续主动直伤。",
        "L5：瘴雨双系仍存给盾4，耗毒附虚弱，耗火积冰；免控/双抗/净化仍切链，不增第四额外。"),
    "vr_build_execute": (
        "L1：穿甲矢50%穿甲，断空斩基础直伤；裂盾砂另占一行动拆最多12盾。",
        "L2：穿甲矢直伤1.5、断空斩1.9、灵息治疗18；按高防与生存缺口选择。",
        "L3：穿甲矢60%穿甲，断空斩20%穿甲，灵息清一种；砂不当伤害或穿甲。",
        "L4：穿甲矢1.75、断空斩2.2、灵息22；仍两次行动才能拆盾再进攻。",
        "L5：穿甲矢附降防，断空斩出手前敌生命≤30%加倍率，灵息回能；不是必杀或处决。"),
})


def _skill_id(key):
    return SKILL_CODES.get(key, key)


def _name(key):
    key = _skill_id(key)
    return SKILLS[key].at(1).name if key in SKILLS else (ITEMS[key].name if key in ITEMS else EQUIPMENT[key].name)


def validate_guides():
    if set(GUIDES) != {b.id for b in BUILDS} or set(GROWTH_CHOICES) != set(GUIDES):
        raise ValueError("build_guide_missing")
    for build in BUILDS:
        guide = GUIDES[build.id]
        skills = {IDENTITIES[build.identity].special, *build.extras}
        if not {_skill_id(s) for s in guide.core_skills} <= skills:
            raise ValueError("build_core_skill_invalid")
        if not {"vr_eq_" + e for e in guide.core_equipment} <= set(build.equipment):
            raise ValueError("build_core_equipment_invalid")
        if any(len(order) != 4 or {_skill_id(s) for s in order} != skills
               for order in (guide.pvp_order, guide.upgrade_order)):
            raise ValueError("build_order_invalid")
        if len(guide.items) != 3 or len(set(guide.items)) != 3 or any("vr_it_" + i not in ITEMS for i in guide.items):
            raise ValueError("build_item_reference_invalid")
        for alt, replaced, _ in guide.alternatives:
            alt, replaced = _skill_id(alt), _skill_id(replaced)
            if replaced in skills:
                if alt not in SKILLS or alt in skills:
                    raise ValueError("build_skill_alternative_invalid")
            elif replaced in build.equipment:
                if alt not in EQUIPMENT or EQUIPMENT[alt].slot != EQUIPMENT[replaced].slot or alt in build.equipment:
                    raise ValueError(f"build_equipment_alternative_invalid:{build.id}:{alt}:{replaced}")
            else:
                raise ValueError("build_alternative_reference_invalid")
        if len(GROWTH_CHOICES[build.id]) != 5 or not guide.identity_note:
            raise ValueError("build_growth_invalid")


def _possession(run, key):
    actor = run.actor
    if key in SKILLS:
        if key in actor.skills:
            return f"已学L{actor.skills[key]}"
        if any(b["definition"] == key for b in run.books):
            return "已持书，满槽只能卖" if len(actor.skills) == 4 else "已持书，非战斗可学习"
    elif key in ITEMS:
        if actor.items.get(key, 0):
            return f"已持{actor.items[key]}份"
    else:
        worn = [e for e in actor.equipment if e and e["definition"] == key]
        bag = [e for e in run.equipment_bag if e["definition"] == key]
        if worn or bag:
            best = max(GRADES.index(e["grade"]) for e in (*worn, *bag))
            return ("已穿戴" if worn else "已持装备") + f"，最高{best + 1}品阶"
    state = run.nodes.get(run.node["id"], {}) if run.phase in ("reward", "shop") else {}
    offers = state.get("offer", []) if run.phase == "reward" else []
    offers = [*offers, *(r["reward"] for r in state.get("stock", []) if r["stock"])] if run.phase == "shop" else offers
    if any(o.get("definition", o.get("instance", {}).get("definition")) == key for o in offers):
        return "当前候选，尚未获得"
    pool = skill_ids(run.content_version) if key in SKILLS else item_ids(run.content_version) if key in ITEMS else equipment_ids(run.content_version)
    if key not in pool:
        return "本局版本不可取得，仅供新局规划"
    return "本局缺件"


def build_screen(build, index, section, run, catalog):
    guide = GUIDES[build.id]
    special = IDENTITIES[build.identity].special
    skills = (special, *build.extras)
    lines = [build.name + " · " + section, "参考身份：" + IDENTITIES[build.identity].name,
             "固定专属+最多三额外；满后不能替换，只能卖新书。装备五槽，随机不保证凑齐。",
             "身份适配：" + guide.identity_note]
    version = run.content_version if run else CONTENT_VERSION
    available_themes = ROUTE_THEMES if version in ("vr_3", "vr_4") else themes_for(version)
    theme_version = version if set(build.themes) <= set(available_themes) else CONTENT_VERSION
    if section == "联动":
        lines += ["核心技能：" + "、".join(_name(s) for s in guide.core_skills),
                  "核心装备：" + "、".join(EQUIPMENT["vr_eq_" + e].name for e in guide.core_equipment),
                  "三额外：" + "、".join(_name(s) for s in build.extras),
                  "五槽参考：" + " / ".join(EQUIPMENT[e].name for e in build.equipment), *guide.chains,
                  "反制/缺件：" + guide.counters,
                  "主题机会：" + "、".join(theme_name(t, theme_version) for t in build.themes) + "；只是提高部分书/装备出现机会，不是套装保底。"]
        if theme_version != version:
            lines.append("这些主题属于新局规划；当前旧局没有对应路线，不改已保存候选池。")
        for suffix in guide.items:
            key = "vr_it_" + suffix
            lines.append("道具：" + _name(key) + " · " + item_description(ITEMS[key]) + (" · " + _possession(run, key) if run else ""))
        lines.append("战内每份道具占一次主动行动；PVP最多三种各一份，必须本人目录已解锁。PVE掉落不保底。")
    elif section == "成长":
        lines.append("三轮付币强化上限L3/L4/L5；升阶费8/14/24/36，低品阶同装备仍保留机制。")
        lines.append("升级优先：" + " → ".join(_name(s) for s in guide.upgrade_order) + "；先看敌反制与生存缺口，不保证币够全升。")
        lines.extend(GROWTH_CHOICES[build.id])
        for skill in skills:
            lines.append(SKILLS[skill].code + " · " + _name(skill))
            lines.extend(f"L{level} {stage.name}：{skill_description(stage)}" for level, stage in enumerate(SKILLS[skill].stages, 1))
    elif section == "取舍":
        if run:
            actor = run.actor
            lines += [f"本局：{IDENTITIES[actor.identity].name}，额外{len(actor.skills) - 1}/3，{run.coin}币，生命{actor.hp}，能量{actor.energy}"]
            if actor.identity != build.identity:
                lines.append("身份不匹配；本局不能改身份，其他专属若作额外也占槽，参考完整模板仅供新局规划。")
            if len(actor.skills) == 4:
                lines.append("技能已满：缺失技能不能再学，候选书只能卖，不提供替换。")
            lines += [_name(s) + "：" + _possession(run, s) for s in skills]
            lines += [EQUIPMENT[e].name + "：" + _possession(run, e) for e in build.equipment]
            lines += [_name("vr_it_" + i) + "：" + _possession(run, "vr_it_" + i) for i in guide.items]
        else:
            lines.append("当前无活动局；目录解锁只供独立PVP选配，新局仍随机获得。")
        for alternative, replaced, cost in guide.alternatives:
            alt = _skill_id(alternative)
            held = " · " + _possession(run, alt) if run else ""
            lines.append(_name(alt) + "替代" + _name(replaced) + held + "：" + cost + "。")
        lines.append("学习只在空槽与非战斗时规划；升技能/买件会挤占药与下一奇遇强化币。战后不自动回血。")
    else:
        ranks = {(r["kind"], r["definition"]): r["rank"] for r in catalog}
        lines += ["本人的局外目录，不是本局背包：",
                  "身份：" + ("已解锁" if ranks.get(("identity", build.identity)) else "未解锁")]
        lines += [_name(s) + f"：已解L{ranks[('skill', s)]}" if ("skill", s) in ranks else _name(s) + "：未解锁" for s in skills]
        lines += [EQUIPMENT[e].name + (f"：已解{ranks[('equipment', e)]}品阶" if ("equipment", e) in ranks else "：未解锁") for e in build.equipment]
        lines += [_name("vr_it_" + i) + ("：已解锁" if ("item", "vr_it_" + i) in ranks else "：未解锁") for i in guide.items]
        lines += ["参考技能优先序：" + " → ".join(_name(s) for s in guide.pvp_order), guide.pvp_note,
                  "不是逐回合脚本：每回合同快照取首个合法技能，不自动等层/预判意图。均衡/进攻/防守主要改变生命药阈值50%/25%/65%。",
                  "急救药 → 固定净化顺序解厄/澄心/明目 → 缺能药 → 战术符/砂 → 前3回合功能物 → 技能 → 普攻；符须本人先手敌已蓄力，砂须敌盾至少6；道具顺序不能覆写固定净化优先级。",
                  "此页只读，不自动保存或借用未解锁内容；先在PVP编辑中配齐合法技能，再调整顺序。"]
    screen = Screen(lines)
    screen.links = [(name, command(f"构筑建议 {index} {name}")) for name in SECTIONS if name != section]
    screen.links.append(("主菜单", "虚空幻境"))
    return screen


validate_guides()
