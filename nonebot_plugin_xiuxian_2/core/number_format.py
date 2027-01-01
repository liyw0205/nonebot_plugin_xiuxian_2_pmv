from decimal import Decimal, InvalidOperation, localcontext


def format_number(num):
    """核心格式化逻辑：处理小数和单位"""
    if num < 10000:
        # 无单位时直接返回整数（丢弃小数）
        return str(int(num))
    else:
        # 有单位时保留1位小数，并去除末尾的".0"
        formatted = f"{num:.1f}"
        if formatted.endswith(".0"):
            formatted = formatted[:-2]
        return formatted

def _number_to_impl(num):
    """带中文单位的格式化（精确到小数点后2位）"""
    units = [
        "",
        "万",
        "亿",
        "兆",
        "京",
        "垓",
        "秭",
        "穰",
        "沟",
        "涧",
        "正",
        "载",
        "极",
        "恒河沙",
        "阿僧祗",
        "那由他",
        "不思议",
        "无量大",
        "万无量大",
        "亿无量大",
        "兆无量大",
        "京无量大",
        "垓无量大",
        "秭无量大",
        "穰无量大",
        "沟无量大",
        "涧无量大",
        "正无量大",
        "载无量大",
        "极无量大",
    ]

    try:
        num = Decimal(str(num))
        if not num.is_finite():
            num = Decimal(0)
    except (InvalidOperation, TypeError, ValueError):
        num = Decimal(0)

    # 处理负数
    is_negative = False
    if num < 0:
        is_negative = True
        num = num.copy_abs()

    def convert(n, level):
        if level >= len(units) - 1 or n < 10000:
            return n, level
        return convert(n / 10000, level + 1)

    with localcontext() as context:
        context.prec = max(28, len(num.as_tuple().digits))
        num, level = convert(num, 0)

        # 特殊处理：当小数部分为0时显示整数，否则保留1-2位小数
        if num == int(num):
            formatted_num = str(int(num))
        else:
            temp = round(num, 1)
            if temp == int(temp):
                formatted_num = str(int(temp))
            else:
                formatted_num = "{0:.2f}".format(num).rstrip('0').rstrip('.')

    if level >= len(units) - 1 and num >= 10000:
        # Beyond last Chinese unit (极无量大), output compact scientific notation without unit suffix
        exp10 = num.adjusted() + (len(units) - 1) * 4
        mantissa = float(num.scaleb(-num.adjusted()))
        result = f"{mantissa:.2f}".rstrip('0').rstrip('.') + f"e+{exp10}"
        return ("-" + result) if is_negative else result

    result = f"{formatted_num}{units[level]}"

    # 如果是负数，添加负号
    if is_negative:
        result = f"-{result}"

    return result




_NUMBER_TO_INT_CACHE: dict[int, str] = {}


def number_to(num):
    if type(num) is int:
        cached = _NUMBER_TO_INT_CACHE.get(num)
        if cached is not None:
            return cached
        value = _number_to_impl(num)
        if len(_NUMBER_TO_INT_CACHE) >= 16384:
            _NUMBER_TO_INT_CACHE.clear()
        _NUMBER_TO_INT_CACHE[num] = value
        return value
    return _number_to_impl(num)
