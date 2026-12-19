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
        ("棘毒刺/毒沼加毒 → 身份首次加毒多1层，腐蚀针命中多1层 → 敌人至少带4层毒时蚀骨坠生效；孢衣只在成功加毒时给盾。",
         "毒爆消耗最早到期的毒，立即造成伤害；第3阶段起，消耗足够毒层且敌人还活着时才能回血。要保留毒持续伤害，还是消耗毒来回血，需自己选择。",
         "清明在下一回合成功清除负面状态 → 提高攻击、触发守心佩护盾和断惑镜回能；没有负面状态时不会获得这些效果。"),
        (("S21", "S20", "用回春直接回血，但失去清明的延后净化和守心佩、断惑镜的配合效果"),
         ("vr_eq_healer_ring", "vr_eq_guard_charm", "青囊提高毒爆实际恢复的生命，不提高药品恢复量；失去守心佩的净化护盾"),
         ("vr_eq_cinder_spore", "vr_eq_venom_pendant", "腐烬珠需要另外点火并真的引爆，得留个槽位学火系技能；会失去单毒持续伤害加成")),
        "毒棘卫的毒抗、净化和护盾会减少毒造成的生命损失；第5阶段毒刺的穿甲不能无视毒抗。没有腐蚀针也能用专属技能或毒沼叠毒。",
        ("S20", "S16", "S13", "S01"),
        "毒爆排前面时，有毒就会引爆，不会自动等到3层；毒沼排前面则可能先叠毒。无冷却的专属技能排第一，可能让后面的技能一直没机会用。",
        ("hp_50", "antidote", "energy_35"), ("S13", "S16", "S20", "S01"),
        "棘药客首次加毒多1层，最适合这套搭配；其他身份学S01要占一个额外技能位，可放弃毒沼，但毒持续时间和叠毒速度会下降。"),
    "vr_build_ember": BuildGuide(
        ("S02", "S14"), ("fire_seed", "ash_coat"),
        ("燎火弹/焚风加火 → 攻击已经带火的敌人，烬纹杖才会补火 → 引燃消耗火层，火种坠提高引爆伤害。",
         "确实消耗了火层，才会触发灰烬衣/余烬环护盾；身份首次少耗1层，因此只有1层火时，首次引燃不消耗火，也不给这些护盾。",
         "回春实际恢复生命 → 青囊额外回血；喝药不触发。加火、引爆、治疗都要各用一次行动。"),
        (("S30", "S15", "用灵流替焚风补充能量，专属技能仍能加火；失去焚风叠火和虚弱效果"),
         ("S24", "S15", "改用净刃清除敌人的增益，但少一个加火技能"),
         ("vr_eq_cinder_spore", "vr_eq_ember_ring", "要另留技能位学毒系，才能在引爆毒火时回能；失去消耗火层或反伤时获得的护盾")),
        "灰烬巨像有50%火抗，净息会清火，护盾也能挡伤；没有烬纹杖仍能用专属技能加火，换其他防具则失去灰烬衣的配合效果。",
        ("S21", "S14", "S15", "S02"),
        "引燃排前面时，有火就会消耗，不会等火叠满；焚风优先则更常加火。专属技能排第一，可能让引燃一直没机会用。",
        ("hp_50", "antidote", "energy_35"), ("S14", "S15", "S21", "S02"),
        "灰烬客第一次引爆少消耗1层，能留下火；其他身份可选焚风/引燃/回春三个额外技能，没有位置再学燎火弹。"),
    "vr_build_mirror": BuildGuide(
        ("S09", "S25"), ("echo_blade", "twin_ring"),
        ("鹰眼强化下一次攻击的每一段 → 双燕击的两段分别判断迷惑、暴击和防御；第二段实际扣到生命，回响才会追加伤害。",
         "两段都命中会回1点能量；第3阶段双燕附带的迟缓能给霜纹袍加盾。暴击实际扣到生命才有锐羽追伤，各种追伤共享6点上限。",
         "敌人因迷惑打空 → 折光盾给盾，身份首次触发时回能；汲生按攻击实际扣掉的生命回血，护盾全挡就不回血。"),
        (("S03", "S25", "用霜钉主动挂迟缓，放弃鹰眼的暴击准备；更容易抢先出手和触发霜回铃，但仍要命中"),
         ("S27", "S26", "用缚足替代吸血，配合霜弦弓/霜回铃；需另准备回血手段"),
         ("vr_eq_frost_echo", "vr_eq_feather_pendant", "要求出手前敌人已迟缓、两段均命中且第二段扣血才追伤；本次第3阶段攻击刚加的迟缓不算")),
        "高防御会分别减少两段伤害，护盾会挡住追伤和汲生；迷惑使一段打空，就不算两段都命中。没有回响仍能用连珠回能。",
        ("S25", "S26", "S09", "S04"),
        "鹰眼排前面时，只在自身没有该增益时使用；汲生不检查是否缺血，可能先于双击使用，可把S09提前。自动战斗不会保证这套连招。",
        ("hp_35", "clear_eye", "energy_35"), ("S09", "S25", "S26", "S04"),
        "镜客用迷惑降低敌人命中机会；霜行者也能用这三个额外技能，先用专属挂迟缓配合霜回铃，但没有镜客使敌人打空后的被动。"),
    "vr_build_charge": BuildGuide(
        ("S06", "S17"), ("star_spear", "charge_robe"),
        ("战吼 → 下一回合崩星蓄 → 再下一次行动释放；战吼持续3回合，能覆盖释放。伤害按释放时的攻击计算，战吼被驱散后会变弱。",
         "第3阶段穿甲60%，加断星枪20%达到80%上限；蓄势袍开始蓄力时给8盾，每战两次，第5阶段技能护盾与其他自动护盾共享12点上限。",
         "释放命中 → 蓄光回能；自己的蓄力被敌人成功打断 → 定星每战首次回能，主动取消不触发。反戈/清明要另外各用一次行动。"),
        (("S05", "S22", "用叠垒护盾保护蓄力准备，但失去反戈的反击"),
         ("S18", "S20", "用铁衣代替延后净化，但失去净化后的攻击加成和守心护盾"),
         ("vr_eq_return_star", "vr_eq_star_ring", "开始蓄力时获得一次反击，与反戈只取较强的一次；失去被打断时的回能")),
        "敌人的雷刺/雷裁命中打断、控制、迷惑或先手驱散，会破坏你的蓄力准备，浪费两次行动；没有断星枪也有技能自带的穿甲。",
        ("S20", "S17", "S22", "S06"),
        "反戈排前面会先花一次行动，不能保证战吼后的三步连招；自动战斗在蓄力中会释放，被打断后失去本回合行动。",
        ("hp_50", "clear_eye", "focus"), ("S06", "S17", "S20", "S22"),
        "断星客第一次释放蓄力技获得额外攻击加成；其他身份把S06当额外技能、舍掉S22，保留战吼/清明/蓄力三个额外技能。"),
    "vr_build_reflect": BuildGuide(
        ("S31", "S22"), ("riposte_armor", "healer_ring"),
        ("荆甲按敌人一次直接攻击实际扣掉的生命反伤 → 仍存活时获得技能护盾，也可触发余烬盾；护盾全挡就没有这部分反伤。",
         "反戈与回锋甲只取攻击加成较高的一次反击；敌人命中但被护盾全挡仍可反击。反击与反伤共享每回合20点伤害上限。",
         "回春实际回血时可配合青囊；防御和护盾能保命，但减少实际受伤，也会减少荆甲反伤。致命受击后反伤可能同归于尽，漫游仍算失败。"),
        (("S18", "S22", "铁衣替反戈减伤，失去技能反击且降低反伤基数"),
         ("vr_eq_guard_charm", "vr_eq_healer_ring", "守心仅提升生命上限，本套无清明不触发其盾；已有绳结不能重复佩戴"),
         ("vr_eq_return_star", "vr_eq_ember_ring", "仅新局留槽另学蓄力才提供反击姿态；失去消火/反伤盾")),
        "毒火持续伤害和引爆不触发反伤、反击；有回锋甲时可以不学反戈，但仅按自身攻击的0.5倍反击。没有回锋甲仍可用荆甲与反戈。",
        ("S21", "S31", "S22", "S05"),
        "荆甲/反戈只在效果未生效时补用；叠垒排最后，减少护盾过早挡伤而降低反伤，但自动策略不会专门寻找反伤最高的打法。",
        ("hp_50", "antidote", "iron"), ("S21", "S31", "S22", "S05"),
        "磐甲客首次护盾适合保命，但会减少可用于反伤的生命损失；其他身份保留三个额外技能即可，不能再多加第四个。"),
}
GUIDES.update({
    "vr_build_freeze": BuildGuide(
        ("S03", "S35", "S37"), ("ice_string", "stun_chime"),
        ("先用霜钉挂迟缓，下一次行动用霜锁；第3阶段起，对已迟缓的敌人可积累冰冻控制。震脉眩晕和冰冻共用累计次数，次数足够才能控住首领。",
         "出手前敌人已迟缓，本次成功积累控制次数或控住敌人 → 寒潭弦追伤；真正控住才触发镇魄铃回能。霜纹袍在成功挂迟缓时给盾。",
         "灵息实际恢复生命才给回生盾，第3阶段起还能净化；冰冻会被后续直接攻击打碎，控住后可先治疗或用其他行动，别急着攻击。"),
        (("S10", "S35", "前期用眩晕替霜锁，但失去对已迟缓敌人累计冰冻的效果和较长控制时间"),
         ("S21", "S48", "回春能治疗并清毒火，但失去灵息第5阶段的回能"),
         ("vr_eq_frost_bow", "vr_eq_ice_string", "改为对迟缓敌人的直接攻击加伤，不再靠累计控制次数追伤；没有镇魄仍能累计次数控敌")),
        "免疫或定神会挡住控制；首领要累计3次控制，两回合没继续累计会清零；速度被反超或中迷惑可能打空。没有弦/铃也能控，只是少追伤或回能。",
        ("S48", "S35", "S37", "S03"), "固定顺序不会专门等敌人已迟缓，也不会主动保留冰冻；满血治疗会跳过，冰冻可能被后续直接攻击打破。",
        ("hp_35", "cleanse", "swift"), ("S35", "S37", "S48", "S03"),
        "霜行者先手加专属挂迟缓最省技能位；其他身份舍震脉补S03，仍有三个额外技能，但少一套眩晕控制。"),
    "vr_build_counter": BuildGuide(
        ("S42", "S38"), ("thunder_pike", "thunder_seed"),
        ("看敌人是否已在蓄力，先出手用断势命中打断 → 引雷枪追伤、霆火种加火；取消自己的蓄力不算打断。",
         "能量不足或断势还在冷却时，可用断势符打断；符本身不造成伤害。敌人先释放就无法打断，也不消耗符。",
         "破阵两段都命中时连珠回能；护心盾减少所受伤害，生命/能量药实际恢复时触发补灵盾，喝药仍占一次行动。"),
        (("S29", "S42", "用雷刺命中打断替断势，但失去第3阶段回能和第5阶段累计控制次数"),
         ("S18", "S43", "铁衣保直接减伤，无护心盾与净化"),
         ("vr_eq_plain_sword", "vr_eq_thunder_pike", "无枪仍能阻止释放，只失去成功打断追伤")),
        "敌人没有蓄力，就无法获得打断效果；敌人先出手、控住你或使你因迷惑打空，可能阻止打断。断势符不判断命中，但要在敌人释放前用；没有符就靠技能和防守。",
        ("S43", "S42", "S38", "S03"), "自动技能不会专等蓄力；断势符只在本人先手且敌已有蓄力时选择，急救/净化仍优先。",
        ("hp_35", "disrupt", "energy_35"), ("S42", "S38", "S43", "S03"),
        "霜行者适合抢先出手；镜客也能选这三个额外技能，用迷惑争取出手机会，但首回合没有速度加成。"),
    "vr_build_hunt": BuildGuide(
        ("S50", "S38"), ("meteor_bow", "hunt_token"),
        ("星痕命中会留印记 → 后续破阵双击实际扣到生命，才消耗印记、追伤并获得猎魂盾；本次留印的伤害不会消耗刚留下的印记。",
         "陨星弓要求出手前敌人已有你的旧印记、两段都命中且第二段扣血；霜回铃要求出手前敌人已迟缓，追伤共享6点上限。",
         "星痕仪留印回能和连击技能回能共用1点上限；灵息要实际恢复生命，印记能被净化也会过期，不会叠多层。"),
        (("S09", "S38", "双燕替破阵可在第3阶段挂迟缓，但失去穿甲和破阵第3阶段的回能"),
         ("S40", "S48", "猎瞳换治疗准备暴击，必须改带生命药承担续航"),
         ("vr_eq_echo_blade", "vr_eq_meteor_bow", "回响不要求印但没有标记双击额外条件收益")),
        "护盾全挡、因迷惑少命中一段、印记被净化或到期，都可能阻止后续效果；出手速度也要留意。缺弓/仪仍可星痕后普攻消印，只是少追伤或回能。",
        ("S48", "S50", "S38", "S04"), "星痕的冷却和固定顺序可能让它重复留印，不保证每次都接双击；伤害被护盾全挡时不消印，图鉴里的装备也不会自动借给本局。",
        ("hp_35", "clear_eye", "shield_sunder"), ("S50", "S38", "S48", "S04"),
        "镜客用迷惑降低压力；霜行者也能选这三个额外技能，以专属迟缓配合霜回铃，但没有镜客的迷惑被动。"),
    "vr_build_shield": BuildGuide(
        ("S05", "S39"), ("iron_fist", "shield_flow"),
        ("叠垒/护心给盾 → 垒锋出手前真的耗掉自身盾来加伤害 → 化盾环回1能量；没盾不回能，被敌人打破也不算。",
         "玄铁拳要求出手前有盾且真的打掉血才追伤，耗尽自己的盾也能触发；化盾环就算打空，只要真的耗了盾也回能。",
         "耗盾会降低防护，熔岩衣只在敌人主动攻击耗尽原有护盾后减伤；用灵息配回生盾、战内喝药配补灵盾，都占一次行动。"),
        (("S18", "S43", "用铁衣减伤替护心，但失去护盾和净化"),
         ("vr_eq_plain_cord", "vr_eq_shield_flow", "绳结开场2盾替化盾环，失去耗盾回能但叠垒/垒锋仍可运作"),
         ("vr_eq_plain_sword", "vr_eq_iron_fist", "普通武器仍可配合垒锋耗盾增加攻击加成，但失去出手前有盾、攻击扣血时的追伤")),
        "敌人快速拆盾、持续伤害、驱散防御或让你因迷惑打空，都可能浪费耗盾准备；没有化盾环也能用凝神/能量药，没盾不能靠耗盾回能。",
        ("S48", "S05", "S39", "S43"), "叠垒优先要多花行动；自动顺序不会根据剩余护盾寻找最佳打法，耗盾回能每回合仍最多1点。",
        ("hp_35", "ward", "energy_35"), ("S39", "S05", "S48", "S43"),
        "磐甲客首次护盾+5最适合；其他身份舍护心补S05，三个额外技能为叠垒/垒锋/灵息。"),
    "vr_build_cleanse": BuildGuide(
        ("S46", "S33"), ("venom_fang", "clear_bead"),
        ("敌人实际施加负面状态 → 解厄步立即清除，并按清除种数回血 → 清藤盾给盾、清心回能、净锋追伤；这些自动效果不会继续连锁触发净化。",
         "棘毒刺加毒 → 腐烬爆实际耗毒后追伤，第3阶段起还会转成火；调和回能并减少技能消耗，没有负面状态时不能用解厄。",
         "盈灵瓶要求技能实际恢复生命，而且还有超出缺血量的治疗；满血时治疗不回能。解厄第5阶段/清心/盈灵共享每回合1点回能上限。"),
        (("S20", "S46", "清明延迟净化替立即解厄，失去即时按种数治疗"),
         ("S21", "S49", "回春替回能减耗，需另备能量药"),
         ("vr_eq_plain_cord", "vr_eq_purge_bell", "绳结保初盾，失去净化追伤；净化本身仍有效")),
        "不给负面状态的敌人，净化就没收益；被控住时不能主动解厄，要等控制结束。高毒抗或能清毒的敌人会克制这条进攻链。",
        ("S46", "S49", "S33", "S01"), "没有负面状态时会跳过解厄；自动回能不能让你无限净化，改用清明还要多等一个回合。",
        ("hp_35", "cleanse", "energy_35"), ("S33", "S46", "S49", "S01"),
        "棘药客可省一个加毒技能位；其他身份舍调和补毒沼，三个额外技能分别负责净化、耗毒、加毒，没有位置再加棘毒刺。"),
    "vr_build_mixed": BuildGuide(
        ("S32", "S33", "S34"), ("venom_fang", "cinder_spore"),
        ("瘴雨从第3阶段起加毒又加火 → 腐烬爆实际耗毒并转火 → 霜烬实际耗火；腐烬珠要求耗掉一种后另一种还有层数，才会回能。",
         "双蚀棱只认出手前已有的毒火和主动攻击真扣血；引爆或持续伤害不算直接攻击，要用专属攻击或普攻来触发。",
         "灰烬衣在实际耗火时给盾；补灵印在药品实际恢复时给盾，但药品数量有限。三个额外技能位已满，不能再加治疗/净化。"),
        (("S13", "S32", "毒沼替瘴雨，火由专属提供；失去一次行动同时加毒火的效果"),
         ("S21", "S34", "回春替霜烬回血，专属仍加火，但失去耗火控制；其他身份也没有技能位再加引燃"),
         ("vr_eq_corrosion_needle", "vr_eq_venom_fang", "用腐蚀针加毒替代耗毒追伤，但回能配合仍要求实际消耗层数")),
        "毒火抗性、净化、护盾或提前耗尽其中一种，都可能打断回能配合；第1阶段瘴雨只加毒，还不能单独同时加毒火。缺腐烬珠仍能引爆，但要用凝神/能量药补能量。",
        ("S33", "S34", "S32", "S02"), "引爆优先时，有层数就消耗，不会自动保留另一种或凑齐毒火；喝药/凝神仍占行动，固定顺序可能打断配合。",
        ("hp_50", "antidote", "energy_35"), ("S32", "S33", "S34", "S02"),
        "灰烬客专属加火，第1阶段就能同时加毒火；其他身份要等瘴雨第3阶段，前期可舍霜烬换燎火弹，仍占三个额外技能位。"),
    "vr_build_execute": BuildGuide(
        ("S08", "S07"), ("plain_sword", "city_armor"),
        ("穿甲矢减少防御对伤害的削减，第5阶段还会降防 → 第5阶段断空斩只在出手前敌人生命≤30%时增加攻击加成，不是直接处决。",
         "裂盾砂花一次行动最多拆12点敌方护盾，不扣生命、不消耗印记，也不触发反击或反伤；护盾多时，要考虑先拆盾还是直接穿甲攻击。",
         "灵息治疗/回生盾、战内药/补灵盾保低血收尾；锐羽仅暴击真扣血追伤，不承诺暴击。"),
        (("S38", "S08", "用破阵双击穿甲替穿甲矢，但失去第5阶段降防，两段伤害还会各自扣防御"),
         ("S24", "S48", "净刃替治疗应对敌增益，必须用生命药续航"),
         ("vr_eq_plain_cord", "vr_eq_feather_pendant", "绳结替暴击追伤保初盾，低血技能增幅仍有效")),
        "在你出手前判断敌人生命比例，敌人先回血可能脱离斩杀线；护盾挡伤、迷惑打空、速度慢，以及敌人的反击或反伤，都会影响收尾。缺砂可持续打盾，缺暴击装备也有斩杀攻击加成。",
        ("S48", "S08", "S07", "S03"), "自动出手顺序不会专门等敌人血量到30%以下再斩杀；裂盾砂只在敌方护盾至少6时用，不当作固定伤害道具。",
        ("hp_35", "shield_sunder", "clear_eye"), ("S07", "S08", "S48", "S03"),
        "霜行者抢先出手，更容易赶在敌人回血前攻击；镜客可用相同三个额外技能，以迷惑降低压力，不必再额外学穿甲技能。"),
})
GROWTH_CHOICES = {
    "vr_build_venom": (
        "第1阶段：专属/毒沼加毒，毒爆可消耗毒立即打伤害；清明只在有负面状态时有用。",
        "第2阶段：可先把毒沼延长到4次伤害，或提高毒爆每层伤害；保留毒与提前引爆各有代价。",
        "第3阶段：专属加3层、毒沼加4层，更快满足蚀骨坠条件；毒爆实际消耗至少2层且敌人存活时回血4，清明可清3种负面。",
        "第4阶段：毒沼持续5次伤害，更适合留毒；毒爆每层伤害7，可提前引爆。消耗掉的毒不会继续造成持续伤害。",
        "第5阶段：毒刺在敌人至少有4层毒时穿甲，只提高直接攻击；毒沼护盾4、毒爆回血6、净化护盾4都要满足触发条件，可按保命或杀敌需求选择。"),
    "vr_build_ember": (
        "第1阶段：专属加火、引燃耗火、回春回血；首次引爆少耗1层，不代表能一直免费获得护盾。",
        "第2阶段：加火技能的攻击、引燃每层伤害、回春治疗都提高；币不足时先看缺伤害还是缺生命。",
        "第3阶段：专属加3火、焚风加4火，引燃最多消耗5层；回春可清一种毒火状态，帮助应对持续伤害。",
        "第4阶段：直接攻击更强，引燃每层伤害6、回春治疗30；仍需选择留火配烬纹杖，还是消耗火尽快打伤害。",
        "第5阶段：焚风附虚弱，专属对燃烧敌人加伤；引燃实际耗至少3层才获技能护盾4，回春能清两种毒火状态。"),
    "vr_build_mirror": (
        "第1阶段：鹰眼提高下一次攻击各段的暴击；双击两段命中才触发连珠回能，迷惑或护盾可能阻止第二段扣血追伤。",
        "第2阶段：双段攻击加成、鹰眼暴击、汲生直接攻击提高，但两段仍分别扣防御。",
        "第3阶段：双燕两段命中后挂迟缓2，触发霜纹护盾并为下一次霜回铃准备；鹰眼穿甲10%，汲生回血上限15。",
        "第4阶段：直接攻击更强，并可利用迷惑转虚弱；伤害被护盾全挡时，汲生再强也不会回血。",
        "第5阶段：双燕迟缓3，鹰眼穿甲20%、暴击提高45%（总50%），汲生按60%回血、上限18；仍占行动，也仍需要命中。"),
    "vr_build_charge": (
        "第1阶段：战吼持续3回合，可覆盖蓄力和释放；先用反戈或清明都要另花一次准备行动。",
        "第2阶段：蓄力攻击倍率3.4、战吼攻击提高30%、反戈攻击倍率1.0，可选择强化爆发或反击。",
        "第3阶段：蓄力穿甲60%，配断星枪达到80%；战吼速度+2，反戈反击后给盾4，清明可清3种负面。",
        "第4阶段：释放攻击倍率3.8、战吼35%、反戈1.2；被打断仍会浪费两次行动，等级高不保证能释放。",
        "第5阶段：开始蓄力时技能给盾6，蓄势袍给盾8，共享自动护盾12点上限；战吼速度+3、反戈盾6、清明成功盾4，可按敌人下一步强化。"),
    "vr_build_reflect": (
        "第1阶段：荆甲按实际生命损失的20%反伤，上限10；反戈0.8与回锋甲0.5只取较高攻击倍率反击。先有盾会降低荆甲反伤。",
        "第2阶段：荆甲反伤25%、反戈攻击倍率1.0、回春治疗25；资源有限时，看实际受伤和缺血量再升级。",
        "第3阶段：反伤后仍存活时给盾3，反击后给盾4，叠垒防御+2；回春清一种毒火，持续伤害不触发反伤或反击。",
        "第4阶段：荆甲反伤35%、反戈攻击倍率1.2、回春治疗30；反伤仍要自己先受伤，并非无损循环。",
        "第5阶段：荆甲反伤上限12、反伤后盾5，反戈反击后盾6，叠垒防御+4，回春清两种毒火；反击和反伤共享20点上限，自动护盾共享12点上限。"),
}
GROWTH_CHOICES.update({
    "vr_build_freeze": (
        "第1阶段：霜钉先挂迟缓，震脉累计眩晕次数；霜锁还不能对已迟缓敌人累计冰冻，治疗另占行动。",
        "第2阶段：霜锁迟缓延到3回合，震脉直接攻击提高；控住敌人所需的累计次数不变。",
        "第3阶段：霜锁对已迟缓敌人累计冰冻，震脉累计控制并追伤，灵息清一种负面；首领仍要累计3次控制。",
        "第4阶段：霜锁迟缓使速度-4，震脉穿甲20%，灵息治疗22；冰冻仍会被直接攻击打碎。",
        "第5阶段：霜锁控制被阻挡时给盾，震脉可打断蓄力，灵息实际回血后回能1；共享自动护盾12、回能1上限。"),
    "vr_build_counter": (
        "第1阶段：断势命中正在蓄力的敌人才打断；破阵两段穿甲10%，护心给盾，断势符可代替一次打断。",
        "第2阶段：断势攻击倍率1.2、破阵每段0.75、护心盾20；仍要在敌人释放前出手才能打断。",
        "第3阶段：成功打断回能1，破阵两段命中回能1，两者共享回能上限；护心清迟缓。",
        "第4阶段：断势攻击倍率1.5、破阵穿甲30%、护心减伤15%；迷惑仍能使技能打空。",
        "第5阶段：成功打断后再累计眩晕，破阵两段命中会挂迟缓，护心清虚弱；断势符不会附带技能升级后的额外效果。"),
    "vr_build_hunt": (
        "第1阶段：星痕留印后可追伤2，后续双击或普攻实际扣生命才消印；装备只认出手前已有的印记。",
        "第2阶段：星痕攻击倍率1.1、破阵两段0.75、灵息治疗18，可按保命或触发印记的需求升级。",
        "第3阶段：印记追伤3，破阵两段命中回能，灵息清一种负面；星痕仪与技能共享回能1上限。",
        "第4阶段：印记延至4回合，破阵穿甲30%，灵息治疗22；净化印记或护盾全挡仍能阻止效果。",
        "第5阶段：消印回能，破阵迟缓为下一次霜回铃准备，灵息实际回血后回能；共享回能1、追伤6上限。"),
    "vr_build_shield": (
        "第1阶段：叠垒给盾，垒锋最多耗8盾提高攻击加成；化盾环要实际耗盾才回能，没盾不触发。",
        "第2阶段：垒锋最多耗12盾，护心盾20，灵息治疗18；耗盾再多也只回能1。",
        "第3阶段：垒锋穿甲20%，叠垒防御+2，护心清迟缓，灵息清一种负面。",
        "第4阶段：垒锋基础攻击倍率1.3，护心减伤15%，灵息治疗22；仍需选择耗盾攻击还是留盾保命。",
        "第5阶段：垒锋实际耗盾后防御+3，叠垒防御+4，护心清虚弱，灵息回能；各类自动效果仍共享原有上限。"),
    "vr_build_cleanse": (
        "第1阶段：解厄最多清一种负面，每清一种回血4；腐烬爆耗毒，调和回能3，没有负面不能用解厄。",
        "第2阶段：解厄清两种负面，腐烬爆最多耗4层，调和回能4；先看敌人是否施加负面。",
        "第3阶段：解厄清除成功给盾4，腐烬爆耗毒最多转2火，调和清一种负面；不会连锁重复净化。",
        "第4阶段：解厄清三种负面，腐烬爆每层伤害5，调和减耗延长2回合；清除种数多不代表实际回血一样多。",
        "第5阶段：解厄回能1，耗毒附虚弱，调和给盾6；清心/盈灵与技能共享回能1上限。"),
    "vr_build_mixed": (
        "第1阶段：瘴雨只加毒，火靠灰烬专属；腐烬爆耗毒、霜烬耗火，耗尽的层数不能继续保留。",
        "第2阶段：瘴雨毒持续4次伤害，腐烬爆最多耗4层，霜烬每层伤害5；能量药和凝神都占行动。",
        "第3阶段：瘴雨同时加火，腐烬爆转火最多2层，霜烬耗火后挂迟缓；腐烬珠要求另一种仍有层数。",
        "第4阶段：瘴雨加更多毒层，腐烬爆每层伤害5，霜烬最多耗4层；双蚀棱只在后续主动直接攻击时生效。",
        "第5阶段：瘴雨在毒火都还存在时给盾4，耗毒附虚弱，耗火累计冰冻；免疫控制、毒火抗性和净化仍会破坏配合，也不能多学第四个额外技能。"),
    "vr_build_execute": (
        "第1阶段：穿甲矢穿甲50%，断空斩直接攻击；裂盾砂另占一次行动，最多拆12盾。",
        "第2阶段：穿甲矢攻击倍率1.5、断空斩1.9、灵息治疗18；按敌人防御和自身缺血量选择。",
        "第3阶段：穿甲矢穿甲60%，断空斩穿甲20%，灵息清一种负面；裂盾砂不造成伤害，也不算穿甲。",
        "第4阶段：穿甲矢攻击倍率1.75、断空斩2.2、灵息治疗22；仍要用两次行动才能先拆盾再攻击。",
        "第5阶段：穿甲矢附降防，断空斩在出手前敌人生命≤30%时增加攻击加成，灵息回能；不是必杀或处决。"),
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
            return f"已学第{actor.skills[key]}阶段"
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
            return ("已穿戴" if worn else "已持装备") + f"，最高第{best + 1}品阶"
    state = run.nodes.get(run.node["id"], {}) if run.phase in ("reward", "shop") else {}
    offers = state.get("offer", []) if run.phase == "reward" else []
    offers = [*offers, *(r["reward"] for r in state.get("stock", []) if r["stock"])] if run.phase == "shop" else offers
    if any(o.get("definition", o.get("instance", {}).get("definition")) == key for o in offers):
        return "当前候选，尚未获得"
    pool = skill_ids(run.content_version) if key in SKILLS else item_ids(run.content_version) if key in ITEMS else equipment_ids(run.content_version)
    if key not in pool:
        return "这局没有此物品或技能，仅供新局规划"
    return "本局缺件"


def build_screen(build, index, section, run, catalog):
    guide = GUIDES[build.id]
    special = IDENTITIES[build.identity].special
    skills = (special, *build.extras)
    lines = [build.name + " · " + section, "参考身份：" + IDENTITIES[build.identity].name,
             "身份专属固定，另外最多学三个技能；学满后不能替换，只能卖新书。装备有五个位置，随机掉落不保证能凑齐。",
             "适合的身份：" + guide.identity_note]
    version = run.content_version if run else CONTENT_VERSION
    available_themes = ROUTE_THEMES if version in ("vr_3", "vr_4") else themes_for(version)
    theme_version = version if set(build.themes) <= set(available_themes) else CONTENT_VERSION
    if section == "联动":
        lines += ["核心技能：" + "、".join(_name(s) for s in guide.core_skills),
                  "核心装备：" + "、".join(EQUIPMENT["vr_eq_" + e].name for e in guide.core_equipment),
                   "三个额外技能：" + "、".join(_name(s) for s in build.extras),
                   "五件装备参考：" + " / ".join(EQUIPMENT[e].name for e in build.equipment), *guide.chains,
                   "要注意的敌人和缺少装备时的打法：" + guide.counters,
                   "更容易找到所需奖励的主题：" + "、".join(theme_name(t, theme_version) for t in build.themes) + "；只是提高部分书/装备出现机会，不保证凑齐。"]
        if theme_version != version:
            lines.append("这些主题仅供新局规划；当前这局没有对应路线，已有奖励不会改变。")
        for suffix in guide.items:
            key = "vr_it_" + suffix
            lines.append("道具：" + _name(key) + " · " + item_description(ITEMS[key]) + (" · " + _possession(run, key) if run else ""))
        lines.append("战斗中每用一份道具占一次行动；PVP最多三种各一份，必须自己已解锁。漫游不保证掉落。")
    elif section == "成长":
        lines.append("三轮花币强化最高分别到第3/第4/第5阶段；升级费用8/14/24/36币。同一装备品阶低，也保留特殊效果。")
        lines.append("升级优先：" + " → ".join(_name(s) for s in guide.upgrade_order) + "；先看敌人的克制手段和自己是否缺血，不保证币够全部升级。")
        lines.extend(GROWTH_CHOICES[build.id])
        for skill in skills:
            lines.append(SKILLS[skill].code + " · " + _name(skill))
            lines.extend(f"第{level}阶段 {stage.name}：{skill_description(stage)}" for level, stage in enumerate(SKILLS[skill].stages, 1))
    elif section == "取舍":
        if run:
            actor = run.actor
            lines += [f"本局：{IDENTITIES[actor.identity].name}，额外{len(actor.skills) - 1}/3，{run.coin}币，生命{actor.hp}，能量{actor.energy}"]
            if actor.identity != build.identity:
                lines.append("身份与推荐不同；本局不能改身份，学其他身份的专属也占额外技能位，完整推荐仅供新局规划。")
            if len(actor.skills) == 4:
                lines.append("技能已满：缺失技能不能再学，候选书只能卖，不提供替换。")
            lines += [_name(s) + "：" + _possession(run, s) for s in skills]
            lines += [EQUIPMENT[e].name + "：" + _possession(run, e) for e in build.equipment]
            lines += [_name("vr_it_" + i) + "：" + _possession(run, "vr_it_" + i) for i in guide.items]
        else:
            lines.append("当前没有进行中的漫游；已解锁内容可在PVP中选择，但新漫游仍要靠随机奖励获得。")
        for alternative, replaced, cost in guide.alternatives:
            alt = _skill_id(alternative)
            held = " · " + _possession(run, alt) if run else ""
            lines.append(_name(alt) + "替代" + _name(replaced) + held + "：" + cost + "。")
        lines.append("只有不在战斗中、还有额外技能位时才能学习；升级技能或买装备会减少买药和下次奇遇强化的钱。战后不自动回血。")
    else:
        ranks = {(r["kind"], r["definition"]): r["rank"] for r in catalog}
        lines += ["自己已解锁、可供PVP选择的内容，不是本局背包：",
                  "身份：" + ("已解锁" if ranks.get(("identity", build.identity)) else "未解锁")]
        lines += [_name(s) + f"：已解锁第{ranks[('skill', s)]}阶段" if ("skill", s) in ranks else _name(s) + "：未解锁" for s in skills]
        lines += [EQUIPMENT[e].name + (f"：已解锁第{ranks[('equipment', e)]}品阶" if ("equipment", e) in ranks else "：未解锁") for e in build.equipment]
        lines += [_name("vr_it_" + i) + ("：已解锁" if ("item", "vr_it_" + i) in ranks else "：未解锁") for i in guide.items]
        lines += ["参考技能优先序：" + " → ".join(_name(s) for s in guide.pvp_order), guide.pvp_note,
                   "不是按固定剧本轮流出招：每回合根据当时状态，使用顺序中第一个能用的技能，不会等毒火叠满或猜敌人下一步。均衡/进攻/防守主要把喝生命药的血线设为50%/25%/65%。",
                   "急救药 → 按解厄/澄心/明目顺序净化 → 缺能时用药 → 战术符/砂 → 前3回合的功能道具 → 技能 → 普攻；符要求自己先出手且敌人已蓄力，砂要求敌方护盾至少6；调整道具顺序不会改变固定净化优先级。",
                   "此页只供查看，不自动保存，也不会借给你未解锁的内容；先在PVP编辑中选好可用技能，再调整顺序。"]
    screen = Screen(lines)
    screen.links = [(name, command(f"构筑建议 {index} {name}")) for name in SECTIONS if name != section]
    screen.links.append(("主菜单", "虚空幻境"))
    return screen


validate_guides()
