"""
PancakeSwap V3 Quoter Integration
Используется для получения точных котировок свопов и разложения затрат на impact+fee vs execution slippage
"""
import logging
from typing import Optional, Dict, Any
from web3 import Web3

logger = logging.getLogger("pancake_quoter")

# PancakeSwap V3 Quoter V2 на BSC mainnet
PANCAKE_QUOTER_V2 = "0xB048Bbc1Ee6b733FFfCFb9e9CeF7375518e25997"  # BSC mainnet

QUOTER_ABI = [
    {
        "inputs": [
            {"internalType": "address", "name": "tokenIn", "type": "address"},
            {"internalType": "address", "name": "tokenOut", "type": "address"},
            {"internalType": "uint24", "name": "fee", "type": "uint24"},
            {"internalType": "uint256", "name": "amountIn", "type": "uint256"},
            {"internalType": "uint160", "name": "sqrtPriceLimitX96", "type": "uint160"}
        ],
        "name": "quoteExactInputSingle",
        "outputs": [
            {"internalType": "uint256", "name": "amountOut", "type": "uint256"}
        ],
        "stateMutability": "nonpayable",
        "type": "function"
    }
]


class PancakeQuoter:
    """
    Интеграция с PancakeSwap V3 Quoter для получения котировок свопов
    
    Используется для разложения total swap loss на:
    1. Impact + fee loss (oracle_out - quote_out)
    2. Execution slippage loss (quote_out - actual_out)
    """
    
    def __init__(self, web3: Web3):
        """
        Args:
            web3: Web3 instance для on-chain вызовов
        """
        self.web3 = web3
        self.quoter_address = Web3.to_checksum_address(PANCAKE_QUOTER_V2)
        self.quoter_contract = self.web3.eth.contract(
            address=self.quoter_address,
            abi=QUOTER_ABI
        )
    
    def quote_exact_input_single(
        self,
        token_in: str,
        token_out: str,
        fee: int,
        amount_in: int,
        sqrt_price_limit_x96: int = 0
    ) -> Optional[int]:
        """
        Получить котировку для exact input swap
        
        Args:
            token_in: Адрес входного токена
            token_out: Адрес выходного токена
            fee: Fee tier (500 = 0.05%, 3000 = 0.3%, 10000 = 1%)
            amount_in: Количество входного токена (в wei)
            sqrt_price_limit_x96: Лимит цены (0 = без лимита)
        
        Returns:
            Количество выходного токена (в wei) или None при ошибке
        """
        try:
            token_in_addr = Web3.to_checksum_address(token_in)
            token_out_addr = Web3.to_checksum_address(token_out)
            
            # Вызов quoter
            quote_result = self.quoter_contract.functions.quoteExactInputSingle(
                token_in_addr,
                token_out_addr,
                fee,
                amount_in,
                sqrt_price_limit_x96
            ).call()
            
            return quote_result
            
        except Exception as e:
            logger.debug(f"[PancakeQuoter] Ошибка получения котировки: {e}")
            return None
    
    def decompose_swap_loss(
        self,
        token_in: str,
        token_out: str,
        fee: int,
        amount_in: int,
        oracle_out: int,
        actual_out: int,
        token_out_decimals: int = 18
    ) -> Dict[str, Any]:
        """
        Разложить total swap loss на компоненты
        
        Args:
            token_in: Адрес входного токена
            token_out: Адрес выходного токена
            fee: Fee tier
            amount_in: Количество входного токена (в wei)
            oracle_out: Ожидаемый выход по oracle цене (в wei)
            actual_out: Фактический выход после свопа (в wei)
            token_out_decimals: Decimals выходного токена
        
        Returns:
            Dict с разложением:
            {
                "quote_out": int,  # Выход по котировке Quoter (в wei)
                "impact_fee_loss": int,  # Потеря от impact+fee (oracle - quote, в wei)
                "exec_slippage_loss": int,  # Потеря от execution slippage (quote - actual, в wei)
                "total_loss": int,  # Общая потеря (oracle - actual, в wei)
                "impact_fee_loss_usd": float,  # В USD
                "exec_slippage_loss_usd": float,  # В USD
                "total_loss_usd": float,  # В USD
                "data_source": str  # "quoter" или "oracle_vs_actual"
            }
        """
        try:
            # Получаем котировку от Quoter
            quote_out = self.quote_exact_input_single(
                token_in=token_in,
                token_out=token_out,
                fee=fee,
                amount_in=amount_in
            )
            
            if quote_out is None:
                # Quoter недоступен - используем только oracle vs actual
                logger.warning(
                    "[PancakeQuoter] Quoter недоступен: impact vs slippage не разложены, "
                    "используем только total loss"
                )
                total_loss = max(0, oracle_out - actual_out)
                
                # Конвертируем в USD (приблизительно, нужна цена токена)
                total_loss_decimal = total_loss / (10 ** token_out_decimals)
                # TODO: Получить реальную цену token_out для конвертации в USD
                total_loss_usd = 0.0  # Будет вычислено позже с реальной ценой
                
                return {
                    "quote_out": None,
                    "impact_fee_loss": 0,
                    "exec_slippage_loss": 0,
                    "total_loss": total_loss,
                    "impact_fee_loss_usd": 0.0,
                    "exec_slippage_loss_usd": 0.0,
                    "total_loss_usd": total_loss_usd,
                    "data_source": "oracle_vs_actual"
                }
            
            # Разложение:
            # impact_fee_loss = max(0, oracle_out - quote_out)
            # exec_slippage_loss = max(0, quote_out - actual_out)
            # total_loss = max(0, oracle_out - actual_out)
            
            impact_fee_loss = max(0, oracle_out - quote_out)
            exec_slippage_loss = max(0, quote_out - actual_out)
            total_loss = max(0, oracle_out - actual_out)
            
            # Конвертируем в decimal для USD (приблизительно)
            impact_fee_loss_decimal = impact_fee_loss / (10 ** token_out_decimals)
            exec_slippage_loss_decimal = exec_slippage_loss / (10 ** token_out_decimals)
            total_loss_decimal = total_loss / (10 ** token_out_decimals)
            
            # TODO: Получить реальную цену token_out для конвертации в USD
            # Пока возвращаем в decimal, конвертация в USD будет сделана позже
            impact_fee_loss_usd = 0.0
            exec_slippage_loss_usd = 0.0
            total_loss_usd = 0.0
            
            return {
                "quote_out": quote_out,
                "impact_fee_loss": impact_fee_loss,
                "exec_slippage_loss": exec_slippage_loss,
                "total_loss": total_loss,
                "impact_fee_loss_usd": impact_fee_loss_usd,  # Будет вычислено позже
                "exec_slippage_loss_usd": exec_slippage_loss_usd,  # Будет вычислено позже
                "total_loss_usd": total_loss_usd,  # Будет вычислено позже
                "data_source": "quoter"
            }
            
        except Exception as e:
            logger.error(f"[PancakeQuoter] Ошибка разложения swap loss: {e}", exc_info=True)
            # Fallback: только total loss
            total_loss = max(0, oracle_out - actual_out)
            return {
                "quote_out": None,
                "impact_fee_loss": 0,
                "exec_slippage_loss": 0,
                "total_loss": total_loss,
                "impact_fee_loss_usd": 0.0,
                "exec_slippage_loss_usd": 0.0,
                "total_loss_usd": 0.0,
                "data_source": "error"
            }

