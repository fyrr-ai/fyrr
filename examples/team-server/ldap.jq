# Keep the clients and sample group IDs. Only the directory grants membership.
def attribute($model; $ldap):
  {name: $model, providerId: "user-attribute-ldap-mapper", config: {
    "user.model.attribute": [$model], "ldap.attribute": [$ldap],
    "read.only": ["true"], "always.read.value.from.ldap": [($model != "username" | tostring)]
  }};

(env.LDAP_VENDOR == "ad") as $ad |
(if $ad then "sAMAccountName" else "uid" end) as $login |
del(.identityProviders, .defaultGroups) |
.components["org.keycloak.storage.UserStorageProvider"] = [{
  name: "company", providerId: "ldap",
  config: {
    enabled: ["true"], priority: ["0"], vendor: [if $ad then "ad" else "other" end],
    editMode: ["READ_ONLY"], syncRegistrations: ["false"], importEnabled: ["true"],
    cachePolicy: ["NO_CACHE"], trustEmail: ["true"],
    connectionUrl: [env.LDAP_URL], startTls: [(env.LDAP_URL | startswith("ldap://") | tostring)],
    connectionPooling: ["false"], useTruststoreSpi: ["always"],
    authType: ["simple"], bindDn: [env.LDAP_BIND_DN], bindCredential: ["${LDAP_BIND_PASSWORD}"],
    usersDn: [env.LDAP_USERS_DN], searchScope: ["2"], pagination: ["true"],
    usernameLDAPAttribute: [$login], rdnLDAPAttribute: [if $ad then "cn" else "uid" end],
    uuidLDAPAttribute: [if $ad then "objectGUID" else "entryUUID" end],
    userObjectClasses: [if $ad then "person, organizationalPerson, user" else "inetOrgPerson" end],
    customUserSearchFilter: [if $ad then "(objectCategory=person)" else "(!(pwdAccountLockedTime=*))" end]
  },
  subComponents: {"org.keycloak.storage.ldap.mappers.LDAPStorageMapper": [
    attribute("username"; $login), attribute("email"; "mail"),
    attribute("firstName"; "givenName"), attribute("lastName"; "sn"),
    {name: "groups", providerId: "group-ldap-mapper", config: {
      "groups.dn": [env.LDAP_GROUPS_DN], mode: ["READ_ONLY"],
      "group.name.ldap.attribute": ["cn"], "membership.ldap.attribute": ["member"],
      "group.object.classes": [if $ad then "group" else "groupOfNames" end],
      "preserve.group.inheritance": ["false"],
      "user.roles.retrieve.strategy": [if $ad then "LOAD_GROUPS_BY_MEMBER_ATTRIBUTE_RECURSIVELY"
                                      else "LOAD_GROUPS_BY_MEMBER_ATTRIBUTE" end]
    }},
    if $ad then {name: "account", providerId: "msad-user-account-control-mapper", config: {"always.read.enabled.value.from.ldap": ["true"]}} else empty end
  ]}
}]
