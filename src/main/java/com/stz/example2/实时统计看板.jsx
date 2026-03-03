import React, { useState, useEffect, useCallback } from 'react';
import { TrendingUp, TrendingDown, DollarSign, Undo2, XCircle, Clock } from 'lucide-react';

export default function MerchantStatsApp() {
  // ==================== 模拟实时数据流 ====================
  const [merchants, setMerchants] = useState({});
  const [events, setEvents] = useState([]);
  const [isRunning, setIsRunning] = useState(false);
  const [selectedMerchant, setSelectedMerchant] = useState(null);

  // 模拟 CDC 事件生成
  const generateEvent = useCallback(() => {
    const merchantIds = ['MCH001', 'MCH002', 'MCH003', 'MCH004'];
    const mchNo = merchantIds[Math.floor(Math.random() * merchantIds.length)];
    
    const eventTypes = [
      { state: 2, type: 'PAYMENT_SUCCESS', amount: Math.floor(Math.random() * 500) + 50 },
      { state: 5, type: 'ORDER_REFUND', amount: Math.floor(Math.random() * 200) + 10 },
      { state: 4, type: 'ORDER_CANCEL', amount: Math.floor(Math.random() * 100) + 5 },
    ];
    
    const eventType = eventTypes[Math.floor(Math.random() * eventTypes.length)];
    const orderId = `ORD${Date.now()}${Math.floor(Math.random() * 1000)}`;

    return {
      orderId,
      mchNo,
      amount: eventType.amount,
      state: eventType.state,
      eventType: eventType.type,
      timestamp: Date.now(),
    };
  }, []);

  // 处理事件（模拟 Flink 处理）
  const processEvent = useCallback((event) => {
    setMerchants(prev => {
      const stats = prev[event.mchNo] || {
        mchNo: event.mchNo,
        successAmount: 0,
        refundAmount: 0,
        cancelAmount: 0,
        netAmount: 0,
        lastUpdate: new Date(),
      };

      const newStats = { ...stats };

      if (event.eventType === 'PAYMENT_SUCCESS') {
        newStats.successAmount += event.amount;
        newStats.netAmount += event.amount;
      } else if (event.eventType === 'ORDER_REFUND') {
        newStats.refundAmount += event.amount;
        newStats.netAmount -= event.amount;
      } else if (event.eventType === 'ORDER_CANCEL') {
        newStats.cancelAmount += event.amount;
        newStats.netAmount -= event.amount;
      }

      newStats.lastUpdate = new Date();
      return { ...prev, [event.mchNo]: newStats };
    });

    // 添加到事件日志
    setEvents(prev => [{ ...event, id: `${Date.now()}-${Math.random()}` }, ...prev.slice(0, 49)]);
  }, []);

  // 启动/停止模拟
  useEffect(() => {
    if (!isRunning) return;

    const interval = setInterval(() => {
      const event = generateEvent();
      processEvent(event);
    }, 1200);

    return () => clearInterval(interval);
  }, [isRunning, generateEvent, processEvent]);

  const merchantList = Object.values(merchants).sort((a, b) => b.netAmount - a.netAmount);

  return (
    <div style={{
      minHeight: '100vh',
      background: 'linear-gradient(135deg, #0f172a 0%, #1e293b 100%)',
      fontFamily: '"Segoe UI", "Helvetica Neue", sans-serif',
      color: '#fff',
      padding: '2rem',
    }}>
      {/* Header */}
      <div style={{ marginBottom: '2rem' }}>
        <h1 style={{
          fontSize: '2.5rem',
          fontWeight: '700',
          marginBottom: '0.5rem',
          background: 'linear-gradient(to right, #60a5fa, #34d399)',
          backgroundClip: 'text',
          WebkitBackgroundClip: 'text',
          WebkitTextFillColor: 'transparent',
        }}>
          🏪 实时商户交易统计
        </h1>
        <p style={{ fontSize: '1rem', color: '#94a3b8' }}>
          基于 Flink CDC 的实时数据处理演示
        </p>
      </div>

      {/* 控制按钮 */}
      <div style={{
        display: 'flex',
        gap: '1rem',
        marginBottom: '2rem',
      }}>
        <button
          onClick={() => setIsRunning(!isRunning)}
          style={{
            padding: '0.75rem 1.5rem',
            fontSize: '1rem',
            fontWeight: '600',
            border: 'none',
            borderRadius: '0.5rem',
            cursor: 'pointer',
            background: isRunning ? '#ef4444' : '#10b981',
            color: 'white',
            transition: 'all 0.3s',
          }}
          onMouseEnter={(e) => e.target.style.transform = 'scale(1.05)'}
          onMouseLeave={(e) => e.target.style.transform = 'scale(1)'}
        >
          {isRunning ? '⏸ 停止' : '▶ 开始模拟'}
        </button>
        
        <button
          onClick={() => {
            setMerchants({});
            setEvents([]);
          }}
          style={{
            padding: '0.75rem 1.5rem',
            fontSize: '1rem',
            fontWeight: '600',
            border: 'none',
            borderRadius: '0.5rem',
            cursor: 'pointer',
            background: '#6366f1',
            color: 'white',
            transition: 'all 0.3s',
          }}
          onMouseEnter={(e) => e.target.style.transform = 'scale(1.05)'}
          onMouseLeave={(e) => e.target.style.transform = 'scale(1)'}
        >
          🔄 重置数据
        </button>
      </div>

      {/* 主要统计数据面板 */}
      <div style={{
        display: 'grid',
        gridTemplateColumns: 'repeat(auto-fit, minmax(280px, 1fr))',
        gap: '1.5rem',
        marginBottom: '2rem',
      }}>
        {/* 总成功金额 */}
        <StatCard
          icon={<TrendingUp size={32} />}
          title="总支付成功"
          value={merchantList.reduce((sum, m) => sum + m.successAmount, 0)}
          color="#10b981"
          bgColor="rgba(16, 185, 129, 0.1)"
        />

        {/* 总退款金额 */}
        <StatCard
          icon={<TrendingDown size={32} />}
          title="总已退款"
          value={merchantList.reduce((sum, m) => sum + m.refundAmount, 0)}
          color="#ef4444"
          bgColor="rgba(239, 68, 68, 0.1)"
        />

        {/* 总撤销金额 */}
        <StatCard
          icon={<XCircle size={32} />}
          title="总已撤销"
          value={merchantList.reduce((sum, m) => sum + m.cancelAmount, 0)}
          color="#f59e0b"
          bgColor="rgba(245, 158, 11, 0.1)"
        />

        {/* 总净额 */}
        <StatCard
          icon={<DollarSign size={32} />}
          title="总净交易额"
          value={merchantList.reduce((sum, m) => sum + m.netAmount, 0)}
          color="#3b82f6"
          bgColor="rgba(59, 130, 246, 0.1)"
        />
      </div>

      {/* 主体内容 - 两列布局 */}
      <div style={{
        display: 'grid',
        gridTemplateColumns: '1fr 1fr',
        gap: '2rem',
      }}>
        {/* 左列：商户列表 */}
        <div style={{
          background: 'rgba(30, 41, 59, 0.8)',
          border: '1px solid rgba(148, 163, 184, 0.2)',
          borderRadius: '1rem',
          padding: '1.5rem',
          backdropFilter: 'blur(10px)',
        }}>
          <h2 style={{ fontSize: '1.5rem', fontWeight: '600', marginBottom: '1rem' }}>
            📊 商户实时排行
          </h2>

          {merchantList.length === 0 ? (
            <p style={{ color: '#94a3b8', textAlign: 'center', padding: '2rem' }}>
              点击"开始模拟"查看实时数据...
            </p>
          ) : (
            <div style={{ display: 'flex', flexDirection: 'column', gap: '0.75rem', maxHeight: '500px', overflowY: 'auto' }}>
              {merchantList.map((merchant, idx) => (
                <MerchantCard
                  key={merchant.mchNo}
                  merchant={merchant}
                  rank={idx + 1}
                  isSelected={selectedMerchant === merchant.mchNo}
                  onClick={() => setSelectedMerchant(merchant.mchNo)}
                />
              ))}
            </div>
          )}
        </div>

        {/* 右列：事件日志 + 详情 */}
        <div style={{
          background: 'rgba(30, 41, 59, 0.8)',
          border: '1px solid rgba(148, 163, 184, 0.2)',
          borderRadius: '1rem',
          padding: '1.5rem',
          backdropFilter: 'blur(10px)',
        }}>
          <h2 style={{ fontSize: '1.5rem', fontWeight: '600', marginBottom: '1rem' }}>
            📝 实时事件流
          </h2>

          {selectedMerchant && merchants[selectedMerchant] && (
            <MerchantDetail merchant={merchants[selectedMerchant]} />
          )}

          <div style={{ marginTop: '1rem' }}>
            <div style={{
              maxHeight: '350px',
              overflowY: 'auto',
              display: 'flex',
              flexDirection: 'column',
              gap: '0.5rem',
            }}>
              {events.length === 0 ? (
                <p style={{ color: '#94a3b8', textAlign: 'center', padding: '2rem' }}>
                  暂无事件
                </p>
              ) : (
                events.map(event => (
                  <EventItem key={event.id} event={event} />
                ))
              )}
            </div>
          </div>
        </div>
      </div>

      {/* 底部说明 */}
      <div style={{
        marginTop: '3rem',
        padding: '1.5rem',
        background: 'rgba(30, 41, 59, 0.8)',
        border: '1px solid rgba(148, 163, 184, 0.2)',
        borderRadius: '1rem',
        fontSize: '0.9rem',
        color: '#cbd5e1',
      }}>
        <p style={{ marginBottom: '1rem' }}>
          <strong>💡 工作原理：</strong>
        </p>
        <ul style={{ marginLeft: '1.5rem', lineHeight: '1.8' }}>
          <li>MySQL 中的订单发生状态变化</li>
          <li>CDC (Change Data Capture) 捕获这些变化</li>
          <li>Flink 流处理引擎实时处理每个事件</li>
          <li>按商户号聚合统计数据（支付成功、退款、撤销）</li>
          <li>毫秒级延迟更新统计结果</li>
        </ul>
      </div>
    </div>
  );
}

// ==================== 子组件 ====================

function StatCard({ icon, title, value, color, bgColor }) {
  return (
    <div style={{
      background: bgColor,
      border: `2px solid ${color}`,
      borderRadius: '0.75rem',
      padding: '1.5rem',
      display: 'flex',
      alignItems: 'center',
      gap: '1rem',
      transition: 'all 0.3s',
    }}
      onMouseEnter={(e) => e.currentTarget.style.transform = 'translateY(-4px)'}
      onMouseLeave={(e) => e.currentTarget.style.transform = 'translateY(0)'}
    >
      <div style={{ color, fontSize: '2rem' }}>{icon}</div>
      <div>
        <p style={{ fontSize: '0.9rem', color: '#94a3b8', marginBottom: '0.25rem' }}>
          {title}
        </p>
        <p style={{ fontSize: '1.5rem', fontWeight: '700', color }}>
          ¥{value.toLocaleString()}
        </p>
      </div>
    </div>
  );
}

function MerchantCard({ merchant, rank, isSelected, onClick }) {
  return (
    <div
      onClick={onClick}
      style={{
        background: isSelected ? 'rgba(59, 130, 246, 0.2)' : 'rgba(51, 65, 85, 0.5)',
        border: isSelected ? '2px solid #3b82f6' : '1px solid rgba(148, 163, 184, 0.2)',
        borderRadius: '0.5rem',
        padding: '1rem',
        cursor: 'pointer',
        transition: 'all 0.3s',
        display: 'flex',
        justifyContent: 'space-between',
        alignItems: 'center',
      }}
      onMouseEnter={(e) => {
        if (!isSelected) {
          e.currentTarget.style.background = 'rgba(51, 65, 85, 0.7)';
          e.currentTarget.style.borderColor = 'rgba(148, 163, 184, 0.5)';
        }
      }}
      onMouseLeave={(e) => {
        if (!isSelected) {
          e.currentTarget.style.background = 'rgba(51, 65, 85, 0.5)';
          e.currentTarget.style.borderColor = 'rgba(148, 163, 184, 0.2)';
        }
      }}
    >
      <div>
        <p style={{ fontWeight: '600', marginBottom: '0.25rem' }}>
          #{rank} {merchant.mchNo}
        </p>
        <p style={{ fontSize: '0.85rem', color: '#94a3b8' }}>
          更新: {merchant.lastUpdate.toLocaleTimeString()}
        </p>
      </div>
      <p style={{
        fontSize: '1.25rem',
        fontWeight: '700',
        color: merchant.netAmount >= 0 ? '#10b981' : '#ef4444',
      }}>
        ¥{merchant.netAmount.toLocaleString()}
      </p>
    </div>
  );
}

function MerchantDetail({ merchant }) {
  return (
    <div style={{
      background: 'rgba(51, 65, 85, 0.5)',
      border: '1px solid rgba(148, 163, 184, 0.2)',
      borderRadius: '0.5rem',
      padding: '1rem',
      marginBottom: '1rem',
      display: 'grid',
      gridTemplateColumns: '1fr 1fr',
      gap: '1rem',
      fontSize: '0.9rem',
    }}>
      <DetailItem label="商户号" value={merchant.mchNo} />
      <DetailItem label="净额" value={`¥${merchant.netAmount.toLocaleString()}`} color="#10b981" />
      <DetailItem label="支付成功" value={`¥${merchant.successAmount.toLocaleString()}`} color="#3b82f6" />
      <DetailItem label="已退款" value={`¥${merchant.refundAmount.toLocaleString()}`} color="#ef4444" />
      <DetailItem label="已撤销" value={`¥${merchant.cancelAmount.toLocaleString()}`} color="#f59e0b" />
    </div>
  );
}

function DetailItem({ label, value, color = '#cbd5e1' }) {
  return (
    <div>
      <p style={{ color: '#94a3b8', marginBottom: '0.25rem' }}>{label}</p>
      <p style={{ fontWeight: '600', color }}>{value}</p>
    </div>
  );
}

function EventItem({ event }) {
  const getEventColor = (type) => {
    switch (type) {
      case 'PAYMENT_SUCCESS': return '#10b981';
      case 'ORDER_REFUND': return '#ef4444';
      case 'ORDER_CANCEL': return '#f59e0b';
      default: return '#94a3b8';
    }
  };

  const getEventIcon = (type) => {
    switch (type) {
      case 'PAYMENT_SUCCESS': return '✅';
      case 'ORDER_REFUND': return '↩️';
      case 'ORDER_CANCEL': return '❌';
      default: return '📌';
    }
  };

  return (
    <div style={{
      background: 'rgba(51, 65, 85, 0.3)',
      border: `1px solid ${getEventColor(event.eventType)}40`,
      borderRadius: '0.375rem',
      padding: '0.75rem',
      fontSize: '0.85rem',
      display: 'flex',
      justifyContent: 'space-between',
      alignItems: 'center',
      animation: 'slideIn 0.3s ease-out',
    }}>
      <style>{`
        @keyframes slideIn {
          from {
            opacity: 0;
            transform: translateX(-20px);
          }
          to {
            opacity: 1;
            transform: translateX(0);
          }
        }
      `}</style>
      <span>
        <span style={{ marginRight: '0.5rem' }}>{getEventIcon(event.eventType)}</span>
        <span style={{ color: '#cbd5e1' }}>
          {event.mchNo}
        </span>
        <span style={{ color: '#94a3b8', marginLeft: '0.5rem' }}>
          ¥{event.amount}
        </span>
      </span>
      <span style={{ color: '#64748b', fontSize: '0.75rem' }}>
        {event.timestamp % 60}s ago
      </span>
    </div>
  );
}
