/**
 * data_passes has no standalone, exported filter DTO upstream -- unlike runs, logs and
 * lhc_fills, its filter object is built inline inside `listDataPassesHandler` in
 * @aliceo2/bookkeeping/lib/server/controllers/dataPasses.controller.js and never exported.
 * This file transcribes only that field list; every building block it uses (Joi itself, and
 * the enum below) is still imported live from the real package -- nothing here reimplements a
 * validation rule.
 *
 * On a version bump, diff this against `listDataPassesHandler`'s `filter: {...}` object in
 * that file to check for added/removed/changed fields.
 */

const Joi = require("joi");
const {
    NON_PHYSICS_PRODUCTIONS_NAMES_WORDS,
    NON_PHYSICS_PRODUCTIONS_NAMES_TOTAL_LENGTH,
} = require("@aliceo2/bookkeeping/lib/domain/enums/NonPhysicsProductionsNamesWords.js");

module.exports = Joi.object({
    simulationPassIds: Joi.array().items(Joi.number()),
    lhcPeriodIds: Joi.array().items(Joi.number()),
    ids: Joi.array().items(Joi.number()),
    names: Joi.array().items(Joi.string()),
    permittedNonPhysicsNames: Joi.string().max(NON_PHYSICS_PRODUCTIONS_NAMES_TOTAL_LENGTH).custom((value, helper) => {
        const nameTokens = value.split(",");
        const allTokensCorrect = nameTokens.every((token) => NON_PHYSICS_PRODUCTIONS_NAMES_WORDS.includes(token));
        if (!allTokensCorrect) {
            return helper.error(`All permittedNonPhysicsNames must comma delimited list of ${NON_PHYSICS_PRODUCTIONS_NAMES_WORDS}`);
        }
        return nameTokens;
    }),
});
