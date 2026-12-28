package io.ekbatan.test.di;

import io.quarkus.test.junit.QuarkusTestProfile;
import java.util.Map;

/** Switches on one of the own beans in {@link OwnBeans}, by the value of {@link OwnBeans#SWITCH}. */
public abstract class OwnBeanProfile implements QuarkusTestProfile {

    private final String ownBean;

    protected OwnBeanProfile(String ownBean) {
        this.ownBean = ownBean;
    }

    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.of(OwnBeans.SWITCH, ownBean);
    }
}
