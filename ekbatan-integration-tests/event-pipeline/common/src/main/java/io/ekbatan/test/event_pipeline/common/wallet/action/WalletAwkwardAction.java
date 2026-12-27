package io.ekbatan.test.event_pipeline.common.wallet.action;

import io.ekbatan.core.action.Action;
import io.ekbatan.core.domain.Id;
import io.ekbatan.test.event_pipeline.common.wallet.models.Wallet;
import io.ekbatan.test.event_pipeline.common.wallet.models.events.WalletAwkwardEvent;
import io.ekbatan.test.event_pipeline.common.wallet.repository.WalletRepository;
import java.math.BigDecimal;
import java.security.Principal;
import java.time.Clock;

/** Puts the awkward event on a wallet; its params carry an awkward number too. */
public class WalletAwkwardAction extends Action<WalletAwkwardAction.Params, Wallet> {

    private final WalletRepository walletRepository;

    public WalletAwkwardAction(Clock clock, WalletRepository walletRepository) {
        super(clock);
        this.walletRepository = walletRepository;
    }

    @Override
    public Wallet perform(Principal principal, Params params) throws Exception {
        var wallet = walletRepository.getById(params.walletId.getValue());
        var updated =
                wallet.copy().withEvent(new WalletAwkwardEvent(params.walletId)).build();
        plan().update(updated);
        return updated;
    }

    /** {@code eighteenDecimals} is past a double's digits, so the action params are checked too. */
    public record Params(Id<Wallet> walletId, BigDecimal eighteenDecimals) {

        /** The awkward params for this wallet. */
        public static Params of(Id<Wallet> walletId) {
            return new Params(walletId, new BigDecimal("0.123456789012345678"));
        }
    }
}
