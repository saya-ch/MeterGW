import { PrismaClient } from '@prisma/client'
// node:crypto 是 Node 自带的加密工具箱：createHash 算摘要，scryptSync 把密码变成不可逆的密文
import { createHash, scryptSync } from 'node:crypto'

// PrismaClient 是操作数据库的"遥控器"，通过它可以增删改查 MySQL 里的数据
const prisma = new PrismaClient()

// SHA-256 是一种"单向哈希"：把任意字符串变成 64 位十六进制字符串。
// 特点是无法从结果反推原文，所以数据库里只存哈希值，不存明文 API Key。
function sha256(input: string): string {
  return createHash('sha256').update(input).digest('hex')
}

// scrypt 是专门用来存密码的算法（比普通哈希更慢，能抵挡暴力破解）。
// salt（盐）是一段随机字符串，拼在密码前面一起加密，防止两个相同密码得到相同密文。
// 返回值格式是「盐:密文」，以后校验密码时用同样的盐再算一次对比即可。
// 注意：这里写死盐值是为了教学演示能重复运行；正式项目必须为每个用户生成不同的随机盐。
function hashPassword(password: string, salt = 'metergw-dev-salt'): string {
  const derived = scryptSync(password, salt, 32).toString('hex') // 派生出 32 字节并转成 64 位十六进制
  return `${salt}:${derived}`
}

// main 函数把所有初始化步骤串起来。写成 async 是因为数据库操作都是异步的，需要 await 等待结果。
async function main() {
  // 整个脚本是"幂等"的：重复运行多少次，结果都一样（不会插入重复数据，也不会覆盖已有修改）。
  // 靠的是 findFirst（先查有没有）和 upsert（有就跳过、没有才创建）。

  // 第 1 步：创建一个开发用的租户（租户可以理解成一家公司/一个客户）。
  // 先查是否已经存在，存在就直接用，不存在才新建。
  let tenant = await prisma.tenant.findFirst({ where: { name: 'Default Dev Tenant' } })
  if (!tenant) {
    tenant = await prisma.tenant.create({
      data: {
        name: 'Default Dev Tenant',
        // 金额单位是"微元"：1 元 = 1,000,000 微元，所以这里 = 100 元。
        // 用整数存钱可以避免小数计算误差（这是计费系统常见做法）。数字后面的 n 表示 JS 的大整数 BigInt。
        balanceMicros: 100_000_000n,
        rpmLimit: 600, // 每分钟最多 600 次请求（RPM = Requests Per Minute）
        tpmLimit: 200_000, // 每分钟最多 20 万 token（TPM = Tokens Per Minute）
      },
    })
  }

  // 第 2 步：创建一个登录控制台的演示账号（邮箱 + 密码）。
  // upsert = update or insert：如果邮箱已存在就什么都不做（update: {}），否则按 create 创建。
  await prisma.user.upsert({
    where: { email: 'demo@metergw.dev' }, // 按邮箱查找（邮箱在建表时设了唯一约束）
    update: {}, // 空对象 = 已存在时不更新，保护用户后来自己改过的密码
    create: {
      email: 'demo@metergw.dev',
      passwordHash: hashPassword('metergw123'), // 只存加密后的密码，不存明文
      tenantId: tenant.id, // 这个用户属于上面创建的租户
    },
  })

  // 第 3 步：创建一个开发用的 API Key（调用接口时用它证明身份）。
  // 真实的 Key 明文只在这个文件里出现一次，数据库里只存哈希值——丢了没法找回，只能重新建一个。
  const rawDevKey = 'mgw_dev_000000000000000000000001'
  await prisma.apiKey.upsert({
    where: { keyHash: sha256(rawDevKey) }, // 用哈希值查找，和以后鉴权时的查找方式一致
    update: {},
    create: {
      tenantId: tenant.id, // 这个 Key 属于哪个租户
      name: 'Default Dev Key', // 给它起个方便识别的名字
      // 只保留前 12 个字符用于页面上显示成「mgw_dev_0000…」，
      // 这样管理员能认出是哪个 Key，又因为看不到全部明文所以是安全的。
      keyPrefix: rawDevKey.slice(0, 12),
      keyHash: sha256(rawDevKey), // 存进数据库的哈希值
      status: 'ACTIVE', // ACTIVE = 启用；REVOKED = 已吊销（不能再用）
      rpmLimit: 120, // 这个 Key 每分钟最多 120 次请求
      tpmLimit: 60_000, // 这个 Key 每分钟最多 6 万 token
    },
  })

  // 第 4 步：配置两个"假模型"用于本地开发和测试。
  // 客户端请求里的 model 字段填什么名字，就对应这里的 name。
  // upstreams 是真正的模型服务地址；这里指向本机的两个模拟服务（端口 4801 和 4802）。
  await prisma.modelConfig.upsert({
    where: { name: 'mock-gpt-4o-mini' },
    update: {},
    create: {
      name: 'mock-gpt-4o-mini',
      // 数组里第一个是主节点，第二个是备用节点：主节点挂了会自动切到备用节点。
      upstreams: ['http://127.0.0.1:4801', 'http://127.0.0.1:4802'],
      contextWindowTokens: 128_000, // 最多能塞进去 12.8 万 token（输入 + 输出加起来）
      maxOutputTokens: 4_096, // 一次最多生成 4096 token
      // capabilities 描述这个模型"支持什么功能"，网关收到不支持的参数会直接报错。
      capabilities: {
        streaming: true, // 支持流式输出（像 ChatGPT 那样一个字一个字往外蹦）
        tools: true, // 支持工具调用（Function Calling）
        vision: false, // 不支持图片输入
        prompt_cache: true, // 支持提示词缓存（重复的前缀更便宜）
        // reasoning 是"思考模式"。这个普通模型不支持，所以 supported 是 false、档位列表是空的。
        // 下面那个推理模型才支持 low / medium / high 三档思考强度。
        reasoning: { supported: false, efforts: [] },
      },
      // 价格单位是"微元 / 每 1000 token"：
      // 输入每千 token 1000 微元（0.001 元），命中缓存的输入只要 500 微元（半价），输出 4000 微元。
      // 用整数 + 向上取整算钱，全程不用浮点数，避免 0.1 + 0.2 那种精度问题。
      inputPriceMicrosPer1k: 1_000n,
      cachedInputPriceMicrosPer1k: 500n,
      outputPriceMicrosPer1k: 4_000n,
      status: 'ACTIVE', // ACTIVE = 可被使用；DISABLED = 停用
    },
  })

  // 第二个模型是"推理模型"：上下文窗口小一些（6.4 万），但能输出更多内容（8192 token），
  // 价格更贵，不过缓存折扣更大（1000 vs 输入 4000，相当于二五折）。
  await prisma.modelConfig.upsert({
    where: { name: 'mock-deepseek-r1' },
    update: {},
    create: {
      name: 'mock-deepseek-r1',
      upstreams: ['http://127.0.0.1:4801', 'http://127.0.0.1:4802'], // 同样的主备两个节点
      contextWindowTokens: 64_000,
      maxOutputTokens: 8_192,
      capabilities: {
        streaming: true,
        tools: true,
        vision: false,
        prompt_cache: true,
        // 这个模型支持思考模式，允许的强度是 low / medium / high。
        // 客户端传 reasoning_effort 时，网关会检查值是否在这个列表里，不在就报错。
        reasoning: { supported: true, efforts: ['low', 'medium', 'high'] },
      },
      inputPriceMicrosPer1k: 4_000n, // 输入 4000 微元/千 token
      cachedInputPriceMicrosPer1k: 1_000n, // 命中缓存 1000 微元/千 token
      outputPriceMicrosPer1k: 16_000n, // 输出 16000 微元/千 token
      status: 'ACTIVE',
    },
  })

  // 第三个模型是本机真实上游（http://127.0.0.1:3425），方便端到端真实大模型联调与 Playground 演示。
  await prisma.modelConfig.upsert({
    where: { name: 'auto/deepseek-v4.1-flash' },
    update: {},
    create: {
      name: 'auto/deepseek-v4.1-flash',
      upstreams: ['http://127.0.0.1:3425'],
      contextWindowTokens: 1_048_576,
      maxOutputTokens: 393_216,
      capabilities: {
        streaming: true,
        tools: true,
        vision: true,
        prompt_cache: true,
        reasoning: { supported: true, efforts: ['low', 'high', 'max'] },
      },
      inputPriceMicrosPer1k: 2_000n,
      cachedInputPriceMicrosPer1k: 500n,
      outputPriceMicrosPer1k: 8_000n,
      status: 'ACTIVE',
    },
  })

  // 最后在终端打印结果，方便开发者确认种子数据创建成功，并抄走演示账号和 API Key。
  console.log('Seed completed successfully:')
  // balanceMicros 是 BigInt 大整数，直接放进模板字符串会报错，必须先 .toString() 转成普通字符串。
  console.log(`  Tenant ID : ${tenant.id} (balance: ${tenant.balanceMicros.toString()} micros)`)
  console.log('  Demo User : demo@metergw.dev / metergw123')
  console.log(`  Dev Key   : ${rawDevKey}`)
  console.log('  Models    : mock-gpt-4o-mini, mock-deepseek-r1, auto/deepseek-v4.1-flash')
}

// 调用 main 启动整个流程。
main()
  .catch((err) => {
    // 如果中途任何一步出错，打印错误并以状态码 1 退出，让脚本调用方（比如 CI）知道失败了。
    console.error(err)
    process.exit(1)
  })
  .finally(async () => {
    // 不管成功还是失败，最后都要断开数据库连接，否则 Node 进程会一直挂在那里不退出。
    await prisma.$disconnect()
  })
